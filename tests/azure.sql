DECLARE @good nvarchar(max)=N'[{"day":"2026-11-01","status":"mismatch","operations":1,"duplicates":0,"wallet_cents":101,"bank_cents":100,"delta_cents":1,"absolute_cents":1}]';
EXEC dbo.publish_daily @good;
EXEC dbo.publish_daily @good;
DECLARE @bad nvarchar(max)=REPLACE(@good,'"wallet_cents":101','"wallet_cents":99');
BEGIN TRY
    EXEC dbo.publish_daily @bad;
    THROW 50010, 'Invalid amount accepted.', 1;
END TRY
BEGIN CATCH
    IF ERROR_NUMBER() <> 547 THROW;
END CATCH;
BEGIN TRY
    EXEC dbo.publish_daily N'[]';
    THROW 50011, 'Empty array accepted.', 1;
END TRY
BEGIN CATCH
    IF ERROR_NUMBER() <> 50002 THROW;
END CATCH;
IF (SELECT COUNT(*) FROM dbo.reconciliation_daily)<>1 OR
    (SELECT SUM(wallet_cents) FROM dbo.reconciliation_daily)<>101
    THROW 50012, 'Rollback or replay error.', 1;
PRINT 'OK: validation, retry and rollback';
GO
