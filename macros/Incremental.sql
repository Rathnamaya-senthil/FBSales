{% macro write_delta_from_df_with_composite_keys_withtimestamp(target_table, source_model, key_columns, exclude_columns=[]) %}
{# 
    SQL-based macro that replicates your PySpark Delta merge logic,
    with print-style messages like "Incremental records written",
    "Initial Delta Table Created", and "No incremental records".
#}

{% set processed_timestamp = modules.datetime.datetime.now().isoformat() %}

{{ log("============================================================", info=True) }}
{{ log("[START] Delta Merge process started at " ~ processed_timestamp, info=True) }}
{{ log("[TARGET] " ~ target_table, info=True) }}
{{ log("[SOURCE] " ~ source_model, info=True) }}
{{ log("[KEYS] " ~ key_columns | join(', '), info=True) }}
{{ log("[EXCLUDE COLUMNS] " ~ exclude_columns | join(', '), info=True) }}
{{ log("============================================================", info=True) }}

-- Build composite key join condition
{% set key_condition %}
    {{ key_columns | map('string') | map('trim') | map('regex_replace', '^', 'target.') 
                   | zip(key_columns | map('string') | map('trim') | map('regex_replace', '^', 'source.')) 
                   | map('join', ' = ') | join(' AND ') }}
{% endset %}

-- Collect all source columns dynamically
{% set all_columns = adapter.get_columns_in_relation(ref(source_model)) %}

{% set update_columns = [] %}
{% for col in all_columns %}
    {% if col.name not in exclude_columns %}
        {% do update_columns.append(col.name) %}
    {% endif %}
{% endfor %}

{{ log("[INFO] Merge condition: " ~ key_condition, info=True) }}
{{ log("[INFO] Update columns: " ~ update_columns | join(', '), info=True) }}
{{ log("[INFO] Performing incremental merge check...", info=True) }}

-- ⚙️ Check if target table exists
{% if not adapter.get_relation(
        database=target_table.split('.')[0] if '.' in target_table else none,
        schema=target_table.split('.')[0] if '.' not in target_table else target_table.split('.')[1],
        identifier=target_table.split('.')[-1]
    ) %}
    
    {{ log("[STEP] Target Delta table does not exist. Creating initial Delta table...", info=True) }}

    CREATE TABLE IF NOT EXISTS {{ target_table }}
    USING DELTA
    AS
    SELECT
        *,
        '{{ processed_timestamp }}' AS updated_timestamp
    FROM {{ ref(source_model) }};

    {{ log("[SUCCESS] Initial Delta Table Created", info=True) }}

{% else %}

    {{ log("[STEP] Target Delta table found. Performing incremental MERGE...", info=True) }}

    MERGE INTO {{ target_table }} AS target
    USING (
        SELECT
            *,
            '{{ processed_timestamp }}' AS updated_timestamp
        FROM {{ ref(source_model) }}
    ) AS source
    ON {{ key_condition }}
    WHEN MATCHED THEN
        UPDATE SET
        {%- for col in update_columns %}
            target.{{ col }} = source.{{ col }}{{ "," if not loop.last }}
        {%- endfor %}
    WHEN NOT MATCHED THEN
        INSERT (
            {%- for col in all_columns %}
                {{ col.name }}{{ "," if not loop.last }}
            {%- endfor %},
            updated_timestamp
        )
        VALUES (
            {%- for col in all_columns %}
                source.{{ col.name }}{{ "," if not loop.last }}
            {%- endfor %},
            source.updated_timestamp
        )
    ;

    {{ log("[SUCCESS] Incremental records written", info=True) }}

{% endif %}

{{ log("============================================================", info=True) }}
{% endmacro %}
