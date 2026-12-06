{% test one_current_version_per_key(model, key) %}
select {{ key }} from {{ model }} where is_current group by {{ key }} having count(*) <> 1
{% endtest %}
