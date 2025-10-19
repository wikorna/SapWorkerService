using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using CsvHelper;
using CsvHelper.Configuration;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using SapWorkerService.Services;

namespace SapWorkerService.FileProcess
{

    public class PurchaseOrderFileProcessor : IFileProcessor

    {
        private readonly IDbConnectionFactory _db;
        private readonly ILogger<PurchaseOrderFileProcessor> _log;
        private static PurchaseOrderProcessorOptions? _purchaseOrderProcessorOptions;
        public PurchaseOrderFileProcessor(
            IDbConnectionFactory db,
            ILogger<PurchaseOrderFileProcessor> log,
            IOptions<PurchaseOrderProcessorOptions> fp)
        {
            _db = db;
            _log = log;
            _purchaseOrderProcessorOptions = fp.Value;
        }
        

        private static readonly Regex NameRegex = new(@"^P\d+.*\.csv$", RegexOptions.IgnoreCase | RegexOptions.Compiled);
        
        public bool CanProcess(string fileName)
        {
            var name = Path.GetFileName(fileName).ToUpperInvariant();
            return NameRegex.IsMatch(name);
        }

        public async Task ProcessAsync(string path, CancellationToken ct)
        {
            _log.LogInformation("Processing Purchase Order file: {Path}", path);

            // ===== 1) Calculate file hash (SHA-256) + size =====
            byte[] fileHash;
            long fileSizeBytes;
            {
                await using (var fs = new FileStream(
                                 path, FileMode.Open, FileAccess.Read, FileShare.Read,
                                 bufferSize: 1024 * 64, FileOptions.SequentialScan))
                {
                    fileSizeBytes = fs.Length;

#if NET8_0_OR_GREATER
                    using (var sha = SHA256.Create())
                    {
                        fileHash = await sha.ComputeHashAsync(fs, ct);
                    }
                }

#else
                using var sha = SHA256.Create();
                fileHash = sha.ComputeHash(fs);
#endif
            }

            // ===== 2) Read CSV (no header) to capture all records =====
            var cfg = new CsvConfiguration(CultureInfo.InvariantCulture)
            {
                HasHeaderRecord = false,
                TrimOptions = TrimOptions.Trim,
                BadDataFound = null,
                MissingFieldFound = null
            };

            var rows = new List<string[]>();
            using (var reader = new StreamReader(path, Encoding.UTF8, detectEncodingFromByteOrderMarks: true))
            using (var csv = new CsvReader(reader, cfg))
            {
                while (await csv.ReadAsync())
                {
                    ct.ThrowIfCancellationRequested();

                    // ใช้ Parser.Record เพื่อความเข้ากันได้หลายเวอร์ชัน
                    var rec = csv.Context.Parser?.Record ?? csv.Parser?.Record;
                    if (rec is null || rec.Length == 0) continue;


                    var cleaned = new string[rec.Length];
                    for (int i = 0; i < rec.Length; i++)
                        cleaned[i] = rec[i]?.Trim() ?? string.Empty;

                    rows.Add(cleaned);
                }
            }

            if (rows.Count == 0)
            {
                _log.LogWarning("Empty file: {Path}", path);
                return;
            }

            // หา header H1
            var h1 = rows.FirstOrDefault(r => r.Length > 0 && r[0] == "H1");
            if (h1 is null)
                throw new InvalidOperationException("Invalid PO format: missing H1 header.");

            var idx = BuildHeaderIndex(h1);

            // ===== 3) DB work (insert/get batch, then MERGE) =====
            await using (var conn = _db.Create())
            {
                await conn.OpenAsync(ct);

                using (var tx = await conn.BeginTransactionAsync(ct))
                {
                    var d1Count = rows.Count(r => r.Length > 0 && r[0] == "D1");
                    //var fileNameOnly = Path.GetFileName(path);
                    var fileNameOnly = StripProcessingSuffix(Path.GetFileName(path));
                    // TryInsert (เหมือน Item/Forecast): insert ถ้าใหม่, ถ้าซ้ำดึง BatchId เดิม
                    var (inserted, batchId) = await TryInsertBatchWithHashAsync(
                        (SqlConnection)conn,
                        (SqlTransaction)tx,
                        fileNameOnly,
                        fileHash,
                        fileSizeBytes,
                        d1Count,
                        ct);

                    if (!inserted &&
                        _purchaseOrderProcessorOptions!.DuplicatePolicy.Equals("Skip",
                            StringComparison.OrdinalIgnoreCase))
                    {
                        _log.LogInformation("Duplicate file by hash. Reusing existing BatchId={BatchId} for {File}.",
                            batchId, fileNameOnly);
                        // ถ้าต้องการ “skip ทั้งหมดเมื่อซ้ำ” ให้ uncomment 3 บรรทัดถัดไป:
                        await tx.CommitAsync(ct);
                        _log.LogInformation("Skipped MERGE due to duplicate file: {File}", fileNameOnly);
                        return;
                    }

                    _log.LogInformation("New batch inserted. BatchId={BatchId} for {File}.", batchId, fileNameOnly);
                    const string upsertWithLock = """
                                                  MERGE dbo.SAPPurchaseOrderLines WITH (HOLDLOCK) AS T
                                                  USING (VALUES (@BatchId, @PONumber, @ItemNo, @DueDate, @PQty, @DueQty, @UnitPrice, @Amount,
                                                                 @Currency, @UM, @POStatus, @OrderClassification, @Description, @BOIName,
                                                                 @BlanketSeq, @TypeOfParts, @ProductionMonth, @ProductionLot, @DeliverySpot,
                                                                 @PODate, @TypeOfPO, @TypeOfAir, @POComment1, @POComment2, @ShipBy, @ShipTo,
                                                                 @TermsOfTrade, @PaymentTerm))
                                                       AS S(BatchId, PONumber, ItemNo, DueDate, PQty, DueQty, UnitPrice, Amount,
                                                            Currency, UM, POStatus, OrderClassification, Description, BOIName,
                                                            BlanketSeq, TypeOfParts, ProductionMonth, ProductionLot, DeliverySpot,
                                                            PODate, TypeOfPO, TypeOfAir, POComment1, POComment2, ShipBy, ShipTo,
                                                            TermsOfTrade, PaymentTerm)
                                                  ON (T.BatchId = S.BatchId AND T.PONumber = S.PONumber AND T.ItemNo = S.ItemNo AND T.DueDate = S.DueDate)
                                                  WHEN MATCHED THEN UPDATE SET
                                                      PQty = S.PQty,
                                                      DueQty = S.DueQty,
                                                      UnitPrice = S.UnitPrice,
                                                      Amount = S.Amount,
                                                      Currency = S.Currency,
                                                      UM = S.UM,
                                                      POStatus = S.POStatus,
                                                      OrderClassification = S.OrderClassification,
                                                      Description = S.Description,
                                                      BOIName = S.BOIName,
                                                      BlanketSeq = S.BlanketSeq,
                                                      TypeOfParts = S.TypeOfParts,
                                                      ProductionMonth = S.ProductionMonth,
                                                      ProductionLot = S.ProductionLot,
                                                      DeliverySpot = S.DeliverySpot,
                                                      PODate = S.PODate,
                                                      TypeOfPO = S.TypeOfPO,
                                                      TypeOfAir = S.TypeOfAir,
                                                      POComment1 = S.POComment1,
                                                      POComment2 = S.POComment2,
                                                      ShipBy = S.ShipBy,
                                                      ShipTo = S.ShipTo,
                                                      TermsOfTrade = S.TermsOfTrade,
                                                      PaymentTerm = S.PaymentTerm,
                                                      UpdatedAt = SYSDATETIME()
                                                  WHEN NOT MATCHED THEN INSERT
                                                      (BatchId, PONumber, ItemNo, DueDate, PQty, DueQty, UnitPrice, Amount,
                                                       Currency, UM, POStatus, OrderClassification, Description, BOIName,
                                                       BlanketSeq, TypeOfParts, ProductionMonth, ProductionLot, DeliverySpot,
                                                       PODate, TypeOfPO, TypeOfAir, POComment1, POComment2, ShipBy, ShipTo,
                                                       TermsOfTrade, PaymentTerm, CreatedAt)
                                                  VALUES
                                                      (S.BatchId, S.PONumber, S.ItemNo, S.DueDate, S.PQty, S.DueQty, S.UnitPrice, S.Amount,
                                                       S.Currency, S.UM, S.POStatus, S.OrderClassification, S.Description, S.BOIName,
                                                       S.BlanketSeq, S.TypeOfParts, S.ProductionMonth, S.ProductionLot, S.DeliverySpot,
                                                       S.PODate, S.TypeOfPO, S.TypeOfAir, S.POComment1, S.POComment2, S.ShipBy, S.ShipTo,
                                                       S.TermsOfTrade, S.PaymentTerm, SYSDATETIME());
                                                  """;
                    string upsertNoLock = upsertWithLock.Replace(" WITH (HOLDLOCK)", string.Empty);
                    // เลือกตาม config ของคุณ (_purchaseOrderProcessorOptions.EnableMergeLock)
                    string upsert = _purchaseOrderProcessorOptions!.EnableMergeLock ? upsertWithLock : upsertNoLock;
                    int rowsUpserted = 0;

                    foreach (var r in rows)
                    {
                        ct.ThrowIfCancellationRequested();
                        if (r.Length == 0 || r[0] != "D1") continue;

                        string Get(string name) => GetByHeader(r, idx, name);

                        var po = new
                        {
                            BatchId = batchId,
                            PONumber = Get("P/O No."),
                            ItemNo = Get("Item No."),
                            DueDate = ParseDate(Get("Due Date")),
                            //PQty = ParseDecimal(Get("P/O Qty.")),
                            PQty = ParseInt(Get("P/O Qty.")),
                            //DueQty = ParseDecimal(Get("Due Qty.")),
                            DueQty = ParseInt(Get("Due Qty.")),

                            UnitPrice = ParseDecimal(Get("Unit Price")),
                            Amount = ParseDecimal(Get("Amount")),

                            Currency = Get("Currency"),
                            UM = Get("UM"),
                            POStatus = Get("P/O Status"),
                            OrderClassification = Get("Order Classification"),
                            Description = Get("Description"),
                            BOIName = Get("BOI Name"),
                            BlanketSeq = ParseInt(Get("Blanket Seq.")),
                            TypeOfParts = Get("Type of Parts"),
                            ProductionMonth = Get("Production Month"),
                            ProductionLot = Get("Production Lot"),
                            DeliverySpot = Get("Delivery Spot"),
                            PODate = ParseDate(Get("P/O Date")),
                            TypeOfPO = Get("Type of P/O"),
                            TypeOfAir = Get("Type of Air"),
                            POComment1 = Get("PO Comment1"),
                            POComment2 = Get("PO Comment2"),
                            ShipBy = Get("Ship By"),
                            ShipTo = Get("Ship To"),
                            TermsOfTrade = Get("Terms of Trade"),
                            PaymentTerm = Get("Payment term")
                        };

                        int skipped = 0;
                        if (string.IsNullOrWhiteSpace(po.PONumber) || string.IsNullOrWhiteSpace(po.ItemNo) ||
                            po.DueDate is null)
                        {
                            skipped++;
                            continue;
                        }


                        await conn.ExecuteAsync(upsert, po, tx);
                        rowsUpserted++;
                    }

                    await tx.CommitAsync(ct);
                    _log.LogInformation(
                        "PO file imported. BatchId={BatchId}, RowsUpserted={RowsUpserted}, D1={D1}, Size={Size} bytes",
                        batchId, rowsUpserted, d1Count, fileSizeBytes);
                }
            }
        }

        // ===== helpers =====

        private static Dictionary<string, int> BuildHeaderIndex(string[] h1)
        {
            var map = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            for (int i = 1; i < h1.Length; i++)
            {
                var key = (h1[i] ?? string.Empty).Trim();
                if (string.IsNullOrEmpty(key)) continue;
                map[NormalizeHeader(key)] = i;
            }
            return map;
        }

        private static string GetByHeader(string[] row, Dictionary<string, int> idx, string header)
        {
            var norm = NormalizeHeader(header);
            return idx.TryGetValue(norm, out var i)
                ? ((i >= 0 && i < row.Length) ? (row[i] ?? string.Empty).Trim() : string.Empty)
                : string.Empty;
        }

        //private static string NormalizeHeader(string s)
        //{
        //    return s.Replace(" ", "", StringComparison.Ordinal)
        //        .Replace(".", "", StringComparison.Ordinal)
        //        .Replace("_", "", StringComparison.Ordinal)
        //        .ToLowerInvariant();
        //}
        private static string NormalizeHeader(string s)
        {
            if (string.IsNullOrWhiteSpace(s)) return string.Empty;
            var normalized = s;
            foreach (var c in _purchaseOrderProcessorOptions!.HeaderNormalization.RemoveChars)
                normalized = normalized.Replace(c, string.Empty, StringComparison.Ordinal);
            return _purchaseOrderProcessorOptions.HeaderNormalization.ToLower
                ? normalized.ToLowerInvariant()
                : normalized;
        }

        private static decimal ParseDecimal(string s)
        {
            if (string.IsNullOrWhiteSpace(s)) return 0m;
            s = s.Replace(" ", "");
            return decimal.TryParse(s, NumberStyles.Any, CultureInfo.InvariantCulture, out var v)
                ? v
                : (decimal.TryParse(s, NumberStyles.Any, CultureInfo.CurrentCulture, out var v2) ? v2 : 0m);
        }


        private static int? ParseInt(string s)
        {
            if (int.TryParse(s, out var v)) return v;
            return null;
        }

        private static DateTime? ParseDate(string s)
        {
            if (string.IsNullOrWhiteSpace(s)) return null;

            s = s.Trim();
            string[] fmts =
            {
                "d/M/yyyy","dd/M/yyyy","d/MM/yyyy","dd/MM/yyyy",
                "M/d/yyyy","MM/dd/yyyy"
            };
            if (DateTime.TryParseExact(s, fmts, CultureInfo.InvariantCulture, DateTimeStyles.None, out var dt))
                return dt.Date;

            if (DateTime.TryParse(s, out var dt2))
                return dt2.Date;

            return null;
        }

        /// <summary>
        /// พยายาม INSERT Batch (มี FileHash เป็น UNIQUE); ถ้าซ้ำจะคืน BatchId เดิม
        /// </summary>
        private static async Task<(bool Inserted, long BatchId)> TryInsertBatchWithHashAsync(
            SqlConnection conn,
            SqlTransaction tx,
            string fileName,
            byte[] fileHash,
            long fileSizeBytes,
            int rowCount,
            CancellationToken ct)
        {
            try
            {
                var newId = await conn.ExecuteScalarAsync<long>(new CommandDefinition(
                    @"INSERT INTO dbo.SAPPurchaseOrderBatches(FileName, FileHash, FileSizeBytes, [RowCount])
                      OUTPUT INSERTED.BatchId
                      VALUES (@FileName, @FileHash, @FileSizeBytes, @RowCount);",
                    new { FileName = fileName, FileHash = fileHash, FileSizeBytes = fileSizeBytes, RowCount = rowCount },
                    tx, cancellationToken: ct));

                return (true, newId);
            }
            catch (SqlException ex) when (ex.Number is 2601 or 2627) // duplicate key
            {
                var existingId = await conn.ExecuteScalarAsync<long?>(new CommandDefinition(
                    @"SELECT BatchId FROM dbo.SAPPurchaseOrderBatches WHERE FileHash = @FileHash;",
                    new { FileHash = fileHash }, tx, cancellationToken: ct));

                if (existingId is long id)
                    return (false, id);

                // edge case: ชน unique แต่หาไม่เจอ (race/rollback) -> โยนขึ้นให้ retry ที่ระดับสูงกว่า
                throw;
            }
        }
        private static string StripProcessingSuffix(string name)
        {
            const string suffix = ".processing";
            return name.EndsWith(suffix, StringComparison.OrdinalIgnoreCase)
                ? name.Substring(0, name.Length - suffix.Length)
                : name;
        }

    }
}
