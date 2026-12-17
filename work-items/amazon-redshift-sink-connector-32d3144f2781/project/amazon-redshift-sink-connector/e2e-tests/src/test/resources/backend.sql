CREATE VIEW svv_columns AS SELECT *, NULL::text AS remarks, 'NO'::text AS is_autoincrement
    FROM information_schema.columns;
CREATE VIEW svv_tables AS SELECT *, NULL::text AS remarks FROM information_schema.tables;
CREATE TABLE events (seq bigserial, id integer NOT NULL, title varchar(80));
CREATE SEQUENCE tries;
CREATE FUNCTION inject_retry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id = 7 THEN
        IF nextval('tries') = 1 THEN
            RAISE EXCEPTION 'injected write failure' USING ERRCODE = '40001';
        END IF;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER one_retry BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION inject_retry();
CREATE VIEW svv_external_schemas AS SELECT NULL::text AS schemaname WHERE false;
CREATE VIEW local_catalog AS
SELECT table_catalog AS table_cat, table_schema AS table_schem, table_name, column_name,
       CASE udt_name WHEN 'int4' THEN 4 WHEN 'int8' THEN -5 WHEN 'varchar' THEN 12 ELSE 1111 END AS data_type,
       udt_name AS type_name, coalesce(character_maximum_length, numeric_precision) AS column_size,
       NULL::integer AS buffer_length, numeric_scale AS decimal_digits, numeric_precision_radix AS num_prec_radix,
       CASE is_nullable WHEN 'YES' THEN 1 ELSE 0 END AS nullable, NULL::text AS remarks, column_default AS column_def,
       NULL::integer AS sql_data_type, NULL::integer AS sql_datetime_sub,
       character_octet_length AS char_octet_length, ordinal_position, is_nullable,
       NULL::text AS scope_catalog, NULL::text AS scope_schema, NULL::text AS scope_table,
       NULL::integer AS source_data_type,
       CASE WHEN column_default LIKE 'nextval(%' THEN 'YES' ELSE 'NO' END AS is_autoincrement,
       CASE WHEN is_generated='NEVER' THEN 'NO' ELSE 'YES' END AS is_generatedcolumn
FROM information_schema.columns;
