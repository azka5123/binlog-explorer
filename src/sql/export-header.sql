-- Transaction export. Verify target InnoDB/schema before running.
-- External client must stop on errors; warnings/affected counts are checked by application execute only.
SET @bex_sql_mode=@@SESSION.sql_mode, @bex_time_zone=@@SESSION.time_zone, @bex_fk=@@SESSION.foreign_key_checks,
    @bex_client=@@SESSION.character_set_client, @bex_results=@@SESSION.character_set_results,
    @bex_connection=@@SESSION.character_set_connection, @bex_collation=@@SESSION.collation_connection;
SET SESSION sql_mode=CONCAT_WS(',',NULLIF(@bex_sql_mode,''),'STRICT_ALL_TABLES','NO_AUTO_VALUE_ON_ZERO');
SET SESSION time_zone='+00:00';
SET SESSION foreign_key_checks=1;
SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

