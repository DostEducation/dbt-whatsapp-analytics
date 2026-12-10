with
    messages as (select * from {{ ref('stg_messages') }}),

    node_configs as (select * from {{ ref('int_node_labels') }}),

    add_node_info_to_messages as (
        select
            messages.*,
            node_configs.* except (node_label, flow_name, flow_uuid, flow_id, updated_at)
        from messages
            left join node_configs using (flow_uuid, node_label)
    )

select * from add_node_info_to_messages
