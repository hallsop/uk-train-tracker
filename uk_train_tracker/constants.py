class LDBSVWS_API_URLS:
    REFERENCE_DATA = (
        "https://api1.raildata.org.uk/1010-reference-data1_0/LDBSVWS/api/ref/20211101"
    )
    STATION_INFO = "https://api1.raildata.org.uk/1010-nationalrail-knowledgebase-stations-feed-_json_---production5_0"
    QUERY_SERVICE = "https://api1.raildata.org.uk/1010-query-services-and-service-details1_0/LDBSVWS/api/20220120"


class DARWIN_KAFKA:
    BOOTSTRAP_SERVER = "pkc-z3p1v0.europe-west2.gcp.confluent.cloud:9092"
    TOPIC_NAME = "prod-1010-Darwin-Train-Information-Push-Port-IIII2_0-JSON"
    SECURITY_PROTOCOL = "SASL_SSL"
    SASL_MECHANISM = "PLAIN"
    AUTO_OFFSET_RESET = "earliest"
    MAX_POLL_INTERVAL_MS = 500000
    MAX_MESSAGE_AGE_S = 120


class ALLOC_CONSIST_KAFKA:
    BOOTSTRAP_SERVER = "pkc-z3p1v0.europe-west2.gcp.confluent.cloud:9092"
    TOPIC_NAME = "prod-1033-Passenger-Train-Allocation-and-Consist-1_0"
    SECURITY_PROTOCOL = "SASL_SSL"
    SASL_MECHANISM = "PLAIN"
    AUTO_OFFSET_RESET = "earliest"
    MAX_POLL_INTERVAL_MS = 500000
    MAX_MESSAGE_AGE_S = 120


class RAIL_DATA_KAFKA:
    """
    Shared connection details for a single consumer that subscribes to
    multiple Rail Data Marketplace Kafka topics (e.g. Darwin + Alloc/Consist)
    using one underlying connection/consumer group.
    """

    BOOTSTRAP_SERVER = "pkc-z3p1v0.europe-west2.gcp.confluent.cloud:9092"
    SECURITY_PROTOCOL = "SASL_SSL"
    SASL_MECHANISM = "PLAIN"
    AUTO_OFFSET_RESET = "earliest"
    MAX_POLL_INTERVAL_MS = 500000
    MAX_MESSAGE_AGE_S = 120
