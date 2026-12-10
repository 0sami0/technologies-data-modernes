INSTALL httpfs; LOAD httpfs;
CREATE SECRET minio (
    TYPE S3, KEY_ID 'minioadmin', SECRET 'minioadmin',
    ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false
);
