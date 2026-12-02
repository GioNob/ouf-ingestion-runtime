"""Run the pinned Gateway's schema notice route against the CI owner fixture."""
import json
from pathlib import Path
import sys


gateway_root, directory, owner_port, listener, issuer, scope = sys.argv[1:]
sys.path.insert(0, gateway_root)
from tools.release_family_source_api import NOTICE_ID, conversation_resources

upstream = {
    'type': 'roundrobin', 'scheme': 'http', 'nodes': {'127.0.0.1:' + owner_port: 1},
    'timeout': {'connect': 2, 'send': 2, 'read': 8}, 'retries': 0,
}
profile = {
    'gateway.sourceApi.internalHost': '127.0.0.1',
    'gateway.sourceApi.schemaNoticeScope': scope,
    'gateway.sourceApi.readTimeoutSeconds': 8,
    'gateway.requiredAudience': 'gateway',
    'gateway.oidcClientSecretRef': 'fixture-only',
    'gateway.issuerUrl': issuer,
    'caddy.oidcDiscoveryUrl': issuer + '/.well-known/openid-configuration',
    'services.ports.ouf-source-api-adapter': int(owner_port),
    'services.bindings.ouf-source-api-adapter': '127.0.0.1',
    'iam.workloadClients.ingestion': 'workload',
    'gateway.rateLimits.sourceApiNotices.count': 300,
    'gateway.rateLimits.sourceApiNotices.timeWindowSeconds': 60,
}
template = {
    'upstream': upstream, 'labels': {},
    'plugins': {'request-validation': {'body_schema': {'type': 'object', 'properties': {}}}, 'limit-count': {}},
}
predecessor = [{'id': name, 'body': template} for name in ('mcp-source-revision-read', 'mcp-ingestion-status')]
notice = next(route['body'] | {'id': route['id']} for route in conversation_resources(
    lambda name: profile.get(name, 'fixture'), predecessor, schema_change=True) if route['id'] == NOTICE_ID)
fallback = {'id': 'fixture-peers', 'uri': '/*', 'upstream': upstream}
config = {
    'apisix': {'node_listen': int(listener), 'enable_admin': False},
    'plugins': sorted(notice['plugins']),
    'deployment': {'role': 'data_plane', 'role_data_plane': {'config_provider': 'yaml'}},
    'nginx_config': {'worker_processes': 1, 'http': {'enable_access_log': False}},
}
directory = Path(directory)
(directory / 'config.yaml').write_text(json.dumps(config), encoding='utf-8')
(directory / 'apisix.yaml').write_text(json.dumps({'routes': [notice, fallback]}) + '\n#END\n', encoding='utf-8')
