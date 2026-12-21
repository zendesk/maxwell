grammar mysql_create_table;

import mysql_literal_tokens, mysql_idents, mysql_indices, mysql_partition;

create_table:
  create_table_preamble
  (
    create_specifications ( table_creation_option ','? )*
    | create_like_tbl
  );

create_table_preamble: CREATE (TEMPORARY | EXTERNAL)? TABLE if_not_exists? table_name;
create_specifications: '(' create_specification (',' create_specification)* ')';

create_specification:
  column_definition
  | index_definition;

create_like_tbl: '('? LIKE table_name ')'?;

table_creation_option:
	  creation_engine
	| creation_auto_increment
	| creation_avg_row_length
	| creation_character_set
	| creation_checksum
	| creation_collation
	| creation_comment
	| creation_compression
	| creation_connection
	| creation_data_directory
	| creation_delay_key_write
	| creation_index_directory
	| creation_insert_method
	| creation_key_block_size
	| creation_max_rows
	| creation_min_rows
	| creation_pack_keys
	| creation_password
	| creation_row_format
	| creation_stats_auto_recalc
	| creation_stats_persistent
	| creation_stats_sample_pages
	| creation_storage_option
	| creation_tablespace
	| creation_union
	| creation_encryption
	| creation_start_transaction
	| creation_secondary_engine
	| creation_engine_attribute
	| creation_secondary_engine_attribute
	| creation_lakehouse_option
	| creation_mariadb_option
	| partition_by;


creation_engine: ENGINE '='? (id | string_literal | MEMORY | MERGE);
creation_auto_increment: AUTO_INCREMENT '='? integer;
creation_avg_row_length: AVG_ROW_LENGTH '='? integer;
creation_character_set: DEFAULT? ((CHARACTER SET) | CHARSET) '='? charset_name;
creation_checksum:  CHECKSUM '=' integer;
creation_collation: default_collation;
creation_comment: COMMENT '='? string_literal;
creation_connection: CONNECTION '='? string_literal;
creation_data_directory: DATA DIRECTORY '='? string_literal;
creation_delay_key_write: DELAY_KEY_WRITE '='? integer;
creation_index_directory: INDEX DIRECTORY '='? string_literal;
creation_insert_method: INSERT_METHOD '='? (NO | FIRST | LAST);
creation_key_block_size: KEY_BLOCK_SIZE '='? integer;
creation_max_rows: MAX_ROWS '='? integer;
creation_min_rows: MIN_ROWS '='? integer;
creation_pack_keys: PACK_KEYS '='? (integer | DEFAULT);
creation_password: PASSWORD '='? string_literal;
creation_compression: COMPRESSION '='? string_literal;
creation_row_format: ROW_FORMAT '='? (DEFAULT | DYNAMIC | FIXED | COMPRESSED | REDUNDANT | COMPACT | PAGE);
creation_stats_auto_recalc: STATS_AUTO_RECALC '='? (DEFAULT | INTEGER_LITERAL);
creation_stats_persistent: STATS_PERSISTENT '='? (DEFAULT | INTEGER_LITERAL);
creation_stats_sample_pages: STATS_SAMPLE_PAGES '='? (DEFAULT | INTEGER_LITERAL);
creation_storage_option: STORAGE (DISK | MEMORY | DEFAULT);
creation_tablespace: tablespace;
creation_union: UNION '='? '(' name (',' name)* ')';
creation_encryption: ENCRYPTION '='? string_literal;
creation_start_transaction: START TRANSACTION;
creation_secondary_engine: SECONDARY_ENGINE '='? (id | string_literal | NULL);
creation_engine_attribute: ENGINE_ATTRIBUTE '='? string_literal;
creation_secondary_engine_attribute: SECONDARY_ENGINE_ATTRIBUTE '='? string_literal;

// HeatWave Lakehouse external table options (MySQL 9.4+), see
// https://dev.mysql.com/doc/heatwave/en/mys-hw-lakehouse-table-syntax-sql.html
creation_lakehouse_option:
	  FILE_FORMAT '='? skip_parens
	| FILES '='? skip_parens
	| (ALLOW_MISSING_FILES | VERIFY_KEY_CONSTRAINTS | STRICT_LOAD) '='? (integer | DEFAULT)
	| AUTO_REFRESH_SOURCE '='? (string_literal | NONE);

creation_mariadb_option:
	  (TRANSACTIONAL | PAGE_CHECKSUM | SEQUENCE) '='? (integer | DEFAULT)
	| TABLE_CHECKSUM '='? integer
	| ENCRYPTED '=' (YES | NO | DEFAULT | string_literal)
	| PAGE_COMPRESSED '=' (YES | NO | OFF | integer | DEFAULT | string_literal)
	| (ENCRYPTION_KEY_ID | PAGE_COMPRESSION_LEVEL) '=' (integer | DEFAULT | string_literal);

