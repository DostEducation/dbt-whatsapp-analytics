-- One row per (flow_uuid, node_label).
--
-- Messages and flow results carry a node label, not a node uuid. A label is
-- reused across flows, and within one flow it can sit on more than one node,
-- so joining on the label alone repeated every message and answer once per
-- matching node. When a flow uses a label on several nodes, take the first
-- node in the flow.
with
    nodes as (select * from {{ ref("int_nodes") }})

select *
from nodes
qualify
    row_number() over (
        partition by flow_uuid, node_label
        order by node_sequence, node_uuid
    ) = 1
