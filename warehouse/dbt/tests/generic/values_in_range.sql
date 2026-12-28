{% test values_in_range(model, column_name, min_value=None, max_value=None) %}
SELECT {{ column_name }} AS offending_value
FROM {{ model }}
WHERE {{ column_name }} IS NOT NULL
  AND (
    {% if min_value is not none %}
      {{ column_name }} < {{ min_value }}
    {% else %}
      FALSE
    {% endif %}
    {% if max_value is not none %}
      OR {{ column_name }} > {{ max_value }}
    {% endif %}
  )
{% endtest %}
