-- 1. Create Database
IF DB_ID('PriceDWH') IS NULL
BEGIN
    CREATE DATABASE PriceDWH;
END
GO

USE PriceDWH;
GO

-- 2. Create Raw Staging Table expected by ingest.py
IF OBJECT_ID('dbo.stg_products', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.stg_products (
        source_file      NVARCHAR(50),
        url              NVARCHAR(1000),
        name             NVARCHAR(500),
        brandName        NVARCHAR(200),
        price            NVARCHAR(50),
        regularPrice     NVARCHAR(50),
        ratingValue      NVARCHAR(50),
        reviewCount      NVARCHAR(50),
        seller_name      NVARCHAR(300),
        dateDownloaded   NVARCHAR(100),
        availability     NVARCHAR(100),
        images           NVARCHAR(MAX),
        descriptionHtml  NVARCHAR(MAX)
    );
END
GO

-- 3. Create SQL Login for Docker Airflow (Requires SQL Server Mixed Mode Authentication + TCP/IP on Port 1433)
USE master;
GO
IF SUSER_ID('airflow_user') IS NULL
BEGIN
    CREATE LOGIN airflow_user WITH PASSWORD = 'CHANGE_ME_STRONG_PASSWORD', CHECK_POLICY = OFF;
END
GO

USE PriceDWH;
GO
IF USER_ID('airflow_user') IS NULL
BEGIN
    CREATE USER airflow_user FOR LOGIN airflow_user;
    ALTER ROLE db_owner ADD MEMBER airflow_user;
END
GO