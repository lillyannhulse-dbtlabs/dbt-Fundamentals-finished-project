-- This check covers enabled public models in the root project.
with public_models as (
    select
        unique_id,
        original_file_path,
        trim(coalesce("group", '')) = '' as missing_group,
        not coalesce(contract_enforced, false) as missing_contract
    from {{ info_schema('models') }}
    where enabled
        and package_name = (select project_name from {{ info_schema('project') }})
        and access = 'public'
)

select
    unique_id,
    original_file_path,
    concat_ws(
        '; ',
        case when missing_group then 'Set config.group to an owning dbt group' end,
        case when missing_contract then 'Set config.contract.enforced to true and declare column data types' end
    ) as fix
from public_models
where missing_group or missing_contract
