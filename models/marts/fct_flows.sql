with
    flow_results as (select * from {{ ref('int_flow_results') }}),
    flows as (select * from {{ ref('int_flows') }}),
    messages as (select * from {{ ref('fct_messages') }}),

    -- Each contact's latest flow result per flow, by the result's own time
    -- with its id as tie-breaker, and all of that result's answers. (This
    -- used to order by inserted_at, the flow's creation time, which is the
    -- same on every row, so one answer row was picked at random.)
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

    select_latest_response_for_flow_result as (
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

    select_latest_response_for_messages as(
        select
            *
        from add_row_number_for_messages
        where row_number = 1
    ),
    
    inbound_metrics as (
        select
            flows.flow_uuid,
            -- distinct: a result has several answers, so one contact can
            -- match the same node flag more than once.
            count(distinct if(start_node_in_flow = 'Yes', contact_phone, null)) as flows_opted_in,
            count(distinct if(final_node_in_flow = 'Yes', contact_phone, null)) as flows_completed,
            count(
                distinct
                if(
                    flow_success_node_in_flow = 'Yes' and desired_response = 'Yes',
                    contact_phone,
                    null
                )
            ) as flows_succeded
        from flows
        left join select_latest_response_for_flow_result using (flow_uuid)
        group by 1
    ),

    outbound_metrics as (
        select
            flows.flow_uuid,
            count(distinct if(start_node_in_flow = 'Yes', contact_phone, null)) as flows_started
        from flows
        left join select_latest_response_for_messages using (flow_uuid)
        group by 1
    ),

    join_metrics as (
        select
            flows.*except(flow_config_json),
            flows_started,
            flows_opted_in,
            flows_completed,
            flows_succeded
        from flows
        left join inbound_metrics using (flow_uuid)
        left join outbound_metrics using (flow_uuid)
    )

select
    *
from join_metrics
