with
    flow_results as (select * from {{ ref("int_flow_results") }}),
    messages as (select * from {{ ref("fct_messages") }}),

    -- Each contact's latest flow result per flow. int_flow_results has one
    -- row per answer, so a flow result spans several rows. Order by the
    -- result's own time, with its id as tie-breaker. (This used to order by
    -- inserted_at, the flow's creation time, which is the same on every row
    -- of a contact and flow, so one answer row was picked at random.)
    latest_flow_result as (
        select contact_phone, flow_uuid, flow_result_id
        from flow_results
        where flow_result_inserted_at >= '2023-09-01'
        qualify
            row_number() over (
                partition by contact_phone, flow_uuid
                order by flow_result_inserted_at desc, flow_result_id desc
            ) = 1
    ),

    -- All answers of that latest result: a flow counts as opted in, completed
    -- or succeeded if any of its answers is at the start, final or success node.
    select_latest_record_for_flow_result as (
        select flow_results.*
        from flow_results
        inner join latest_flow_result using (contact_phone, flow_uuid, flow_result_id)
    ),

    add_row_number_for_messages as (
        select
            *,
            row_number() over (
                partition by contact_phone, node_label
                order by message_inserted_at desc, message_id desc
            ) as row_number
        from messages
        where message_inserted_at >= '2023-09-01' and message_direction = 'outbound'
    ),

    select_latest_record_for_messages as (
        select * from add_row_number_for_messages where row_number = 1
    ),

    inbound_metrics as (
        select
            contact_phone,
            count(
                distinct
                if(start_node_in_flow = 'Yes', flow_uuid, null)
            ) as flows_opted_in,
            count(
                distinct
                if(final_node_in_flow = 'Yes', flow_uuid, null)
            ) as flows_completed,
            count(
                distinct
                if(
                    flow_success_node_in_flow = 'Yes' and desired_response = 'Yes',
                    flow_uuid,
                    null
                )
            ) as flows_succeeded
        from select_latest_record_for_flow_result
        group by 1
    ),

    outbound_metrics as (
        select
            contact_phone,
            count(
                distinct
                if(
                    start_node_in_flow = 'Yes',
                    flow_uuid,
                    null
                )
            ) as flows_started
        from select_latest_record_for_messages
        group by 1
    ),

    join_metrics as (
        select
            *
        from outbound_metrics
        left join inbound_metrics using (contact_phone)
    )

select *
from join_metrics
