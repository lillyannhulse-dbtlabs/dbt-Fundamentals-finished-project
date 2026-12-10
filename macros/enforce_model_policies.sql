{% macro enforce_model_policies() %}
    {% if not execute %}
        {% do return(none) %}
    {% endif %}

    {% set violations = [] %}
    {% for node in graph.nodes.values() | sort(attribute='unique_id') %}
        {% if node.resource_type == 'model' and node.package_name == project_name %}
            {% do violations.extend(model_policy_violations(node)) %}
        {% endif %}
    {% endfor %}

    {% if violations %}
        {% do exceptions.raise_compiler_error(
            'Model policy violations (' ~ (violations | length) ~ '):\n- '
            ~ (violations | join('\n- '))
        ) %}
    {% endif %}

    {% do log('Model policy checks passed for ' ~ project_name ~ '.', info=true) %}
{% endmacro %}


{% macro model_policy_violations(node) %}
    {% set violations = [] %}
    {% set model_path = node.original_file_path %}
    {% set label = node.name ~ ' (' ~ model_path ~ '): ' %}

    {# This demo path defines which models require PII metadata independently of the tag. #}
    {% if model_path.startswith('models/staging/ci_policy_demo/') %}
        {% set missing = [] %}
        {% set owner = (node.config.get('meta') or {}).get('owner') %}
        {% if not ((node.get('description') or '') | trim) %}
            {% do missing.append('add a model description') %}
        {% endif %}
        {% if 'pii' not in (node.get('tags') or []) %}
            {% do missing.append('add the pii tag to config.tags') %}
        {% endif %}
        {% if owner is not string or not (owner | trim) %}
            {% do missing.append('set config.meta.owner to a non-empty team or person') %}
        {% endif %}
        {% if missing %}
            {% do violations.append('[PII_METADATA] ' ~ label ~ (missing | join('; ')) ~ '.') %}
        {% endif %}
    {% endif %}

    {% if (node.get('access') or node.config.get('access')) == 'public' %}
        {% set missing = [] %}
        {% set contract = node.config.get('contract') or {} %}
        {% if not (node.get('group') or node.config.get('group')) %}
            {% do missing.append('assign the model to an owning dbt group with config.group') %}
        {% endif %}
        {% if contract.get('enforced') is not sameas true %}
            {% do missing.append('set config.contract.enforced: true and declare column data types') %}
        {% endif %}
        {% if missing %}
            {% do violations.append('[PUBLIC_MODEL] ' ~ label ~ (missing | join('; ')) ~ '.') %}
        {% endif %}
    {% endif %}

    {% set staging_name = 'stg_[a-z0-9]+(?:_[a-z0-9]+)*__[a-z0-9]+(?:_[a-z0-9]+)*' %}
    {% if model_path.startswith('models/staging/') and not modules.re.fullmatch(staging_name, node.name) %}
        {% do violations.append('[STAGING_NAME] ' ~ label ~ 'rename the model to stg_<source>__<entity> using lowercase snake_case.') %}
    {% endif %}

    {% do return(violations) %}
{% endmacro %}
