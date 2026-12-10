-- This check applies only to models in the demo PII staging folder.
with model_metadata as (
    select
        unique_id,
        original_file_path,
        trim(coalesce(description, '')) = '' as missing_description,
        not coalesce(list_contains(tags, 'pii'), false) as missing_pii_tag,
        trim(coalesce(json_extract_string(try_cast(meta as json), '$.owner'), '')) = ''
            as missing_owner
    from {{ info_schema('models') }}
    where enabled
        and package_name = (select project_name from {{ info_schema('project') }})
        and starts_with(original_file_path, 'models/staging/ci_policy_demo/')
)

select
    unique_id,
    original_file_path,
    concat_ws(
        '; ',
        case when missing_description then 'Add a model description' end,
        case when missing_pii_tag then 'Add pii to config.tags' end,
        case when missing_owner then 'Set config.meta.owner' end
    ) as fix
from model_metadata
where missing_description or missing_pii_tag or missing_owner
