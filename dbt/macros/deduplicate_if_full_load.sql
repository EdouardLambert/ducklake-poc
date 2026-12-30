{% macro deduplicate_if_full_load (updated_at='updated_at') %}
    {% if var('ingestion_timestamp', '*') == '*' %}
        {% set unique_key = config.get('unique_key') %}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY {{ unique_key }}
            ORDER BY {{ updated_at }} DESC NULLS LAST
        ) = 1
    {% endif %}
{% endmacro %}