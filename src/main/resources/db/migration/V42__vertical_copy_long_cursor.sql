-- The contract allows an opaque cursor of 4096 characters. A B-tree entry holds 2704 bytes, so the page after a long
-- cursor could never be saved. The digest only bounds the index: from_cursor keeps the whole value, and the reader
-- compares that one.
DROP INDEX ouf_ingestion.api_copy_position;
CREATE UNIQUE INDEX api_copy_position ON ouf_ingestion.api_copy_page(copy_id, md5(coalesce(from_cursor,'')));
