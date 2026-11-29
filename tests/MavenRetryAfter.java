import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.http.HttpVersion;
import org.apache.http.client.ServiceUnavailableRetryStrategy;
import org.apache.http.message.BasicHttpResponse;

class MavenRetryAfter {
    public static void main(String[] args) throws Exception {
        Map<String, String> options = Arrays.stream(System.getenv("MAVEN_ARGS").trim().split("\\s+"))
                .map(option -> option.substring(2).split("=", 2))
                .collect(Collectors.toMap(option -> option[0], option -> option[1]));
        String prefix = "aether.connector.http.retryHandler.";
        var statuses = Arrays.stream(options.get(prefix + "serviceUnavailable").split(","))
                .map(Integer::valueOf)
                .collect(Collectors.toSet());
        var constructor = Class.forName(
                "org.eclipse.aether.transport.http.HttpTransporter$ResolverServiceUnavailableRetryStrategy")
                .getDeclaredConstructor(int.class, long.class, long.class, Set.class);
        constructor.setAccessible(true);
        var strategy = (ServiceUnavailableRetryStrategy) constructor.newInstance(
                Integer.parseInt(options.get(prefix + "count")),
                Long.parseLong(options.get(prefix + "interval")),
                Long.parseLong(options.get(prefix + "intervalMax")),
                statuses);

        check(strategy, 429, 61, 61000L);
        check(strategy, 503, 300, 300000L);
        check(strategy, 429, 301, 0L);
    }

    private static void check(ServiceUnavailableRetryStrategy strategy, int status, int seconds, long expected) {
        var response = new BasicHttpResponse(HttpVersion.HTTP_1_1, status, "");
        response.setHeader("Retry-After", Integer.toString(seconds));
        boolean retry = strategy.retryRequest(response, 1, null);
        long delay = strategy.getRetryInterval();
        if (retry != (expected > 0) || delay != expected) {
            throw new AssertionError("HTTP " + status + " with Retry-After " + seconds
                    + " s produced retry=" + retry + " and delay=" + delay + " ms");
        }
    }
}
