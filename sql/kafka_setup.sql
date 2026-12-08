-- Price Tracking Project: Local Kafka SQL Setup

IF DB_ID(N'PriceDWH') IS NULL
BEGIN
    CREATE DATABASE PriceDWH;
END
GO

USE PriceDWH;
GO

IF OBJECT_ID(N'dbo.stg_products', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.stg_products
    (
        availability NVARCHAR(100) NULL,
        brandName NVARCHAR(200) NULL,
        dateDownloaded NVARCHAR(100) NULL,
        name NVARCHAR(500) NULL,
        price DECIMAL(18,2) NULL,
        ratingValue DECIMAL(5,2) NULL,
        regularPrice DECIMAL(18,2) NULL,
        reviewCount INT NULL,
        seller_name NVARCHAR(300) NULL,
        url NVARCHAR(1000) NULL,
        is_synthetic BIT NOT NULL
            CONSTRAINT DF_stg_products_is_synthetic DEFAULT (0),
        asin NVARCHAR(100) NULL,
        snapshot_date DATE NULL,
        source_file NVARCHAR(500) NULL,
        price_key NVARCHAR(700) NULL
    );
END
GO

PRINT 'PriceDWH and dbo.stg_products are ready.';
GO
