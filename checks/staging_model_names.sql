-- Staging model names use a double underscore between the source and entity.
select
    unique_id,
    original_file_path,
    'Rename the model to stg_<source>__<entity> using lowercase snake_case' as fix
from {{ info_schema('models') }}
where enabled
    and package_name = (select project_name from {{ info_schema('project') }})
    and starts_with(original_file_path, 'models/staging/')
    and not regexp_full_match(name, 'stg_[a-z0-9]+(_[a-z0-9]+)*__[a-z0-9]+(_[a-z0-9]+)*')
