
-- Create a table connected to Kafka
CREATE TABLE campus_events (

    -- Define table columns and their data types
    eventId INT,
    studentId STRING,
    eventType STRING,
    department STRING,
    eventTime TIMESTAMP(3),

    -- Set a 30-second watermark for late events
    WATERMARK FOR eventTime
    AS eventTime - INTERVAL '30' SECOND

)

-- Configure Kafka as the data source
WITH (
    'connector' = 'kafka',

    -- Set the Kafka topic name
    'topic' = 'campus-events',

    -- Set the Kafka server address
    'properties.bootstrap.servers' = 'localhost:9092',

    -- Set the consumer group name
    'properties.group.id' = 'tp06-flink',

    -- Read messages from the beginning
    'scan.startup.mode' = 'earliest-offset',

    -- Read data in JSON format
    'format' = 'json'
);


-- Select the results we want to display
SELECT
    window_start,              -- Window start time
    window_end,                -- Window end time
    department,                -- Department name
    COUNT(*) AS checkins       -- Count the check-in events

-- Read data from the campus_events table
FROM TABLE(

    -- Create fixed one-minute time windows
    TUMBLE(
        TABLE campus_events,

        -- Use eventTime as the time column
        DESCRIPTOR(eventTime),

        -- Set each window duration to one minute
        INTERVAL '1' MINUTE
    )
)

-- Keep only student check-in events
WHERE eventType = 'check-in'

-- Group results by time window and department
GROUP BY window_start, window_end, department;
