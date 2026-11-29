import os

from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import MapFunction
from pyflink.table import StreamTableEnvironment


kafka_broker = "kafka:9093"
neo4j_uri = "bolt://neo4j-iteso:7687"
neo4j_user = "neo4j"
neo4j_passwd = os.environ["NEO4J_PASSWORD"]   

event_query = """
MERGE (p:Parking {parking_id: $parking_id})
  SET p.name = $parking_name, p.total_capacity = $capacity
MERGE (s:Space {space_id: $space_id})
  SET s.zone = $zone, s.type = $space_type
MERGE (s)-[:BELONGS_TO]->(p)
MERGE (c:Car {license_plate: $plate})
  SET c.model = $model, c.owner = $owner
MERGE (d:Destination {destination_name: $destination})
MERGE (c)-[g:GOES_TO]->(d)
  SET g.estimated_minutes = $estimated_min
MERGE (c)-[r:PARKED_IN {visit_id: $visit_id}]->(s)
  SET r += $props
"""

metric_query = """
MATCH (p:Parking {parking_id: $parking_id})
MERGE (m:Metric {parking_id: $parking_id, window_start: $w_start, engine: 'flink'})
  SET m.window_end = $w_end, m.entries = $entries, m.exits = $exits,
      m.net_occupancy = $entries - $exits, m.revenue = $revenue
MERGE (p)-[:HAS_METRIC]->(m)
"""

source_ddl = f"""
CREATE TABLE parking_events (
    event_id STRING,
    event_type STRING,
    event_time TIMESTAMP(3),
    visit_id STRING,
    license_plate STRING,
    `model` STRING,
    `owner` STRING,
    parking_id STRING,
    parking_name STRING,
    total_capacity INT,
    space_id STRING,
    `zone` STRING,
    type_space STRING,
    destination STRING,
    estimated_minutes_return INT,
    `minutes` INT,
    total_cost DOUBLE,
    payment_type STRING,
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'parking-events',
    'properties.bootstrap.servers' = '{kafka_broker}',
    'properties.group.id' = 'flink-parking',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
)
"""

window_sql = """
SELECT
    parking_id,
    window_start,
    window_end,
    SUM(CASE WHEN event_type = 'ENTRY' THEN 1 ELSE 0 END) AS entries,
    SUM(CASE WHEN event_type = 'EXIT' THEN 1 ELSE 0 END) AS exits,
    SUM(COALESCE(total_cost, CAST(0 AS DOUBLE))) AS revenue
FROM TABLE(TUMBLE(TABLE parking_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
GROUP BY parking_id, window_start, window_end
"""


class WriteToNeo4j(MapFunction):
    def __init__(self, kind, uri, user, password):
        self.kind = kind          
        self.uri = uri
        self.user = user
        self.password = password
        self.driver = None

    def open(self, runtime_context):
        from neo4j import GraphDatabase
        self.driver = GraphDatabase.driver(self.uri, auth=(self.user, self.password))

    def map(self, row):
        d = row.as_dict()
        fmt = "%Y-%m-%d %H:%M:%S.%f"
        with self.driver.session() as session:
            if self.kind == "event":
                if d["event_type"] == "ENTRY":
                    props = {"entry_time": d["event_time"].strftime(fmt)[:-3]}
                else:
                    props = {"exit_time": d["event_time"].strftime(fmt)[:-3],
                             "minutes": d["minutes"],
                             "total_cost": d["total_cost"],
                             "payment_type": d["payment_type"]}
                params = {"parking_id": d["parking_id"], "parking_name": d["parking_name"],
                          "capacity": d["total_capacity"], "space_id": d["space_id"],
                          "zone": d["zone"], "space_type": d["type_space"],
                          "plate": d["license_plate"], "model": d["model"],
                          "owner": d["owner"], "destination": d["destination"],
                          "estimated_min": d["estimated_minutes_return"],
                          "visit_id": d["visit_id"], "props": props}
                session.run(event_query, params)
                return d["event_type"] + " " + d["license_plate"]
            else:
                params = {"parking_id": d["parking_id"],
                          "w_start": d["window_start"].strftime(fmt)[:-3],
                          "w_end": d["window_end"].strftime(fmt)[:-3],
                          "entries": d["entries"], "exits": d["exits"],
                          "revenue": d["revenue"]}
                session.run(metric_query, params)
                return "window " + d["parking_id"]

    def close(self):
        if self.driver is not None:
            self.driver.close()


env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)
env.enable_checkpointing(10000)   
t_env = StreamTableEnvironment.create(env)
t_env.get_config().set("table.exec.source.idle-timeout", "10 s")

t_env.execute_sql(source_ddl)

events_table = t_env.sql_query("SELECT * FROM parking_events")
metrics_table = t_env.sql_query(window_sql)

(t_env.to_data_stream(events_table)
 .map(WriteToNeo4j("event", neo4j_uri, neo4j_user, neo4j_passwd), output_type=Types.STRING())
 .print())

(t_env.to_data_stream(metrics_table)
 .map(WriteToNeo4j("metric", neo4j_uri, neo4j_user, neo4j_passwd), output_type=Types.STRING())
 .print())

env.execute("parking-flink-neo4j")