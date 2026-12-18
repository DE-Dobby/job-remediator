"""The knowledge graph over the ledger (docs/ontology.md).

    plan        pure parsing: tables out of a Spark plan, infrastructure out of Spark conf
    lineage     writes edges (reads, writes, depends_on, occurred_on, registered_in, ...)
                from evidence, at judgment time; loads OpenLineage events and Iceberg
                snapshot summaries
    queries     the six questions of section 1 (Q1-Q6) as SQL over the ledger
    context     what a judgment learns from them: a caution, a group, and the facts a model
                may be told
    export      the graph as Mermaid or one self-contained HTML page
    demo        a synthetic scenario that fills a scratch schema and answers the questions

The ledger stays the source of truth: the graph is its tables plus a few edge tables
(infra/sql/14-ops-migrate-graph.sql), read generically through the views graph_node and
graph_edge. Nothing here decides an action: it can only add caution or say what other
failures look alike (docs/ontology.md, 6.6).
"""
