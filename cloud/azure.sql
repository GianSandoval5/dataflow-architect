-- Run in the dataflow database as its Entra administrator.
IF OBJECT_ID(N'dbo.reconciliation_daily',N'U') IS NULL
CREATE TABLE dbo.reconciliation_daily(
    [day] date NOT NULL,
    [status] varchar(20) NOT NULL CHECK ([status] IN ('ok','mismatch','wallet_only','bank_only')),
    operations bigint NOT NULL CHECK (operations > 0),
    duplicates bigint NOT NULL CHECK (duplicates >= 0),
    wallet_cents bigint NOT NULL CHECK (wallet_cents >= 0),
    bank_cents bigint NOT NULL CHECK (bank_cents >= 0),
    delta_cents bigint NOT NULL,
    absolute_cents bigint NOT NULL,
    PRIMARY KEY ([day], [status]),
    CHECK (delta_cents=wallet_cents-bank_cents AND absolute_cents>=ABS(delta_cents))
);
GO
CREATE OR ALTER PROCEDURE dbo.publish_daily @payload nvarchar(max)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF @payload IS NULL OR ISJSON(@payload) <> 1 OR LEFT(LTRIM(@payload),1) <> '['
        THROW 50001, 'Expected JSON array.', 1;

    SELECT * INTO #batch FROM OPENJSON(@payload)
    WITH ([day] date 'strict $.day', [status] varchar(20) 'strict $.status',
        operations bigint 'strict $.operations', duplicates bigint 'strict $.duplicates',
        wallet_cents bigint 'strict $.wallet_cents', bank_cents bigint 'strict $.bank_cents',
        delta_cents bigint 'strict $.delta_cents', absolute_cents bigint 'strict $.absolute_cents');
    IF NOT EXISTS (SELECT 1 FROM #batch)
        THROW 50002, 'Empty batch.', 1;
    BEGIN TRY
        BEGIN TRANSACTION;
        DELETE FROM dbo.reconciliation_daily WITH (TABLOCKX);
        INSERT INTO dbo.reconciliation_daily
            ([day],[status],operations,duplicates,wallet_cents,bank_cents,delta_cents,absolute_cents)
            SELECT [day],[status],operations,duplicates,wallet_cents,bank_cents,delta_cents,absolute_cents FROM #batch;
        COMMIT;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0 ROLLBACK;
        THROW;
    END CATCH;
END;
GO
