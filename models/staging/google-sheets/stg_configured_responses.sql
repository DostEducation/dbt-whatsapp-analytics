with
    source as (

        select * from {{ source("whatsapp_analytics_config", "src_configured_responses") }}

    ),

    renamed as (

        select
            id as configured_response_id,
            -- flow_name,
            -- node_type,
            node_label,
            result_input,
            result_category,
            -- question_english,
            desired_response_ as desired_response,
            -- __LOOKUP_question_english,
            -- _airbyte_ab_id,
            -- _airbyte_emitted_at,
            -- _airbyte_normalized_at,
            -- _airbyte_src_outputs,
        from source

    )

-- Rows are matched to answers on (node_label, result_category), and the sheet
-- repeats some pairs, which repeated those answers in int_flow_results.
-- Keep one row per pair: one with an id first, then the lowest id.
select *
from renamed
qualify
    row_number() over (
        partition by node_label, result_category
        order by configured_response_id is null, configured_response_id
    ) = 1