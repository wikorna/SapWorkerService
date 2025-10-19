using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using CsvHelper;
using CsvHelper.Configuration;
using Dapper;
using Microsoft.Extensions.Logging;
using SapWorkerService.Services;

namespace SapWorkerService.FileProcess
{
    public class ItemFileProcessor(
        IDbConnectionFactory db,
        ILogger<ItemFileProcessor> log
    ) : IFileProcessor
    {
        private static readonly Regex NameRegex = new(@"^D\d+.*\.csv$", RegexOptions.IgnoreCase | RegexOptions.Compiled);
        public bool CanProcess(string fileName)
        {
            // คงกติกาเดิมตามที่คุณตั้ง: ไฟล์ขึ้นต้นด้วย 'D' และลงท้าย .CSV
            var name = Path.GetFileName(fileName).ToUpperInvariant();
            //return n.EndsWith(".CSV") && n.StartsWith("D");
            return NameRegex.IsMatch(name);
        }

        public async Task ProcessAsync(string path, CancellationToken ct)
        {
            log.LogInformation("Processing Item file: {Path}", path);

            // ---------- 0) เตรียมข้อมูลไฟล์ + hash (ถ้าตารางรองรับ) ----------
            var fi = new FileInfo(path);
            var fileSize = fi.Length;
            var fileStamp = fi.LastWriteTime;
            byte[]? fileHash = await ComputeSha256Async(path, ct); // 32 bytes

            // ---------- 1) อ่าน CSV ----------
            var cfg = new CsvConfiguration(CultureInfo.InvariantCulture)
            {
                HasHeaderRecord = false,
                TrimOptions = TrimOptions.Trim,
                BadDataFound = null,
                MissingFieldFound = null,
                IgnoreBlankLines = true
            };

            var rows = new List<string[]>();
            using (var reader = new StreamReader(path))
            using (var csv = new CsvReader(reader, cfg))
            {
                while (await csv.ReadAsync())
                {
                    ct.ThrowIfCancellationRequested();

                    var count = csv.Context.Parser!.Record?.Length ?? 0;
                    if (count == 0) continue;

                    var rec = new string[count];
                    for (int i = 0; i < count; i++)
                        rec[i] = csv.GetField(i)?.Trim() ?? string.Empty;

                    rows.Add(rec);
                }
            }

            if (rows.Count == 0)
            {
                log.LogWarning("Empty file: {Path}", path);
                return;
            }

            var h1 = rows.FirstOrDefault(r => r.Length > 0 && r[0].Equals("H1", StringComparison.OrdinalIgnoreCase))
                ?? throw new InvalidOperationException("Invalid Item format: missing H1");
            var h2 = rows.FirstOrDefault(r => r.Length > 0 && r[0].Equals("H2", StringComparison.OrdinalIgnoreCase))
                ?? throw new InvalidOperationException("Invalid Item format: missing H2");

            var idx = BuildCompositeHeaderIndex(h1, h2);

            await using DbConnection conn = db.Create();
            await conn.OpenAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);

            // ---------- 2) Insert Batch (รองรับทั้งสคีมาเก่า/ใหม่) ----------
            long batchId;
            try
            {
                // โหมดใหม่ (ถ้ามีคอลัมน์ครบ + unique index ที่ FileHash)
                batchId = await TryInsertBatchWithHashAsync(conn, tx, path, fileHash, fileSize, fileStamp, ct);
            }
            catch (Microsoft.Data.SqlClient.SqlException ex) when (ex.Number is 2601 or 2627)
            {
                // unique key (เช่น FileHash) ชน -> ไฟล์ซ้ำ
                log.LogInformation("Skip duplicate item file by hash: {File}", path);
                await tx.RollbackAsync(ct);
                return;
            }
            catch (Microsoft.Data.SqlClient.SqlException ex) when (ex.Number is 207 or 208)
            {
                // 207: Invalid column name / 208: Invalid object name
                // => สคีมายังไม่มีคอลัมน์ hash -> fallback แบบเดิม
                log.LogDebug(ex, "Batch hash columns not available; fallback to legacy batch insert.");
                batchId = await conn.ExecuteScalarAsync<long>(@"
INSERT INTO dbo.SAPItemBatches(FileName)
OUTPUT INSERTED.BatchId
VALUES (@FileName);",
                    new { FileName = Path.GetFileName(path) }, tx);
            }

            try
            {
                // ---------- 3) Upsert + Staging ----------
                const string upsertItem = """
                                          MERGE dbo.SAPItems AS T
                                          USING (VALUES (@ItemNo, @Description, @UM, @Vendor, @LastBatchId))
                                                AS S(ItemNo, [Description], UM, Vendor, LastBatchId)
                                          ON (T.ItemNo = S.ItemNo)
                                          WHEN MATCHED THEN UPDATE SET
                                              [Description] = COALESCE(NULLIF(S.[Description], ''), T.[Description]),
                                              UM            = COALESCE(NULLIF(S.UM, ''),           T.UM),
                                              Vendor        = COALESCE(NULLIF(S.Vendor, ''),       T.Vendor),
                                              LastBatchId   = COALESCE(S.LastBatchId,              T.LastBatchId),
                                              UpdatedAt     = SYSDATETIME()
                                          WHEN NOT MATCHED THEN
                                              INSERT (ItemNo, [Description], UM, Vendor, LastBatchId, CreatedAt)
                                              VALUES (S.ItemNo, S.[Description], S.UM, S.Vendor, S.LastBatchId, SYSDATETIME());
                                          """;



                const string insertStaging = """
                                             INSERT INTO dbo.SAPItemImportStaging
                                             (BatchId, ItemCode, ItemName, Uom, VendorCode, UnitPrice,
                                              PONumber, POQty, OldDueDate, NewDueDate, OldDueQty, NewDueQty,
                                              OldTypeOfPO, NewTypeOfPO, OldDeliverySpot, NewDeliverySpot,
                                              OldBOIName, NewBOIName, OldProdMonth, NewProdMonth, OldProdLot, NewProdLot,
                                              PlannerName, BuyerName,OldComment,NewComment)
                                             VALUES
                                             (@BatchId, @ItemCode, @ItemName, @Uom, @VendorCode, @UnitPrice,
                                              @PONumber, @POQty, @OldDueDate, @NewDueDate, @OldDueQty, @NewDueQty,
                                              @OldTypeOfPO, @NewTypeOfPO, @OldDeliverySpot, @NewDeliverySpot,
                                              @OldBOIName, @NewBOIName, @OldProdMonth, @NewProdMonth, @OldProdLot, @NewProdLot,
                                              @PlannerName, @BuyerName,@OldComment,@NewComment);
                                             """;

                int lines = 0;

                foreach (var r in rows)
                {
                    ct.ThrowIfCancellationRequested();
                    if (r.Length == 0 || !r[0].Equals("D1", StringComparison.OrdinalIgnoreCase)) continue;

                    string Get(string h1Key, string? h2Key = null) => GetByCompositeHeader(r, idx, h1Key, h2Key);

                    // ดึงค่าจากไฟล์
                    var code = Get("Item", "number");
                    var name = Get("Item", "description");
                    var um = Get("U/M", null);
                    var vendor = Get("Vendor", "code");

                    if (string.IsNullOrWhiteSpace(code))
                        continue;

                    // ---------- 1) Upsert มาสเตอร์: ใช้ชื่อพารามิเตอร์ที่ SQL ต้องการ ----------
                    var itemCore = new
                    {
                        ItemNo = code,
                        Description = name,
                        UM = um,
                        Vendor = vendor,
                        LastBatchId = batchId
                    };
                    await conn.ExecuteAsync(upsertItem, itemCore, tx);

                    // ---------- 2) Insert ลง staging: ใช้สคีมาเดิมของตาราง staging ----------
                    var data = new
                    {
                        BatchId = batchId,
                        ItemCode = code,     // staging ใช้ชื่อ ItemCode
                        ItemName = name,
                        Uom = um,
                        VendorCode = vendor,
                        UnitPrice = ParseDecimal(Get("Unit", "Price")),
                        PONumber = Get("PO", "number"),
                        POQty = ParseInt(Get("PO", "Qty")),
                        OldDueDate = ParseDate(Get("Old", "Due Date")),
                        NewDueDate = ParseDate(Get("New", "Due Date")),
                        OldDueQty = ParseInt(Get("Old", "Due Qty")),
                        NewDueQty = ParseInt(Get("New", "Due Qty")),
                        OldTypeOfPO = Get("Old", "Type of PO"),
                        NewTypeOfPO = Get("New", "Type of PO"),
                        OldDeliverySpot = Get("Old", "Delivery spot"),
                        NewDeliverySpot = Get("New", "Delivery spot"),
                        OldBOIName = Get("Old", "BOI name"),
                        NewBOIName = Get("New", "BOI name"),
                        OldProdMonth = Get("Old", "Prod.Month"),
                        NewProdMonth = Get("New", "Prod.Month"),
                        OldProdLot = Get("Old", "Prod.Lot"),
                        NewProdLot = Get("New", "Prod.Lot"),
                        PlannerName = Get("Planner", "Name"),
                        BuyerName = Get("Buyer", "Name"),
                        OldComment = Get("Old", "Comment"),
                        NewComment = Get("New", "Comment"),

                    };
                    await conn.ExecuteAsync(insertStaging, data, tx);

                    lines++;
                }


                await tx.CommitAsync(ct);
                log.LogInformation("Item file imported. BatchId={BatchId}, Lines={Lines}", batchId, lines);
            }
            catch (Exception ex)
            {
                await tx.RollbackAsync(ct);
                log.LogError(ex, "Item import failed for file {Path}", path);
                throw;
            }
        }

        // ===== helpers =====

        private static Dictionary<string, int> BuildCompositeHeaderIndex(string[] h1, string[] h2)
        {
            var map = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            int max = Math.Max(h1.Length, h2.Length);

            for (int i = 1; i < max; i++)
            {
                var a = i < h1.Length ? (h1[i] ?? string.Empty).Trim() : string.Empty;
                var b = i < h2.Length ? (h2[i] ?? string.Empty).Trim() : string.Empty;
                string key = string.IsNullOrEmpty(b) ? Normalize(a) : $"{Normalize(a)}|{Normalize(b)}";
                if (!string.IsNullOrEmpty(a))
                    map[key] = i;
            }
            return map;
        }

        private static string GetByCompositeHeader(string[] row, Dictionary<string, int> idx, string h1Key, string? h2Key)
        {
            string key = string.IsNullOrEmpty(h2Key) ? Normalize(h1Key) : $"{Normalize(h1Key)}|{Normalize(h2Key)}";
            return idx.TryGetValue(key, out var i)
                ? ((i >= 0 && i < row.Length) ? (row[i] ?? string.Empty).Trim() : string.Empty)
                : string.Empty;
        }

        private static string Normalize(string s)
            => s.Replace(" ", "", StringComparison.Ordinal)
                .Replace(".", "", StringComparison.Ordinal)
                .ToLowerInvariant();

        private static decimal ParseDecimal(string s)
        {
            if (string.IsNullOrWhiteSpace(s)) return 0m;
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

            string[] fmts = { "d/M/yyyy", "dd/M/yyyy", "d/MM/yyyy", "dd/MM/yyyy", "M/d/yyyy", "MM/dd/yyyy" };
            if (DateTime.TryParseExact(s, fmts, CultureInfo.InvariantCulture, DateTimeStyles.None, out var dt))
                return dt.Date;

            if (DateTime.TryParse(s, out var dt2))
                return dt2.Date;

            return null;
        }

        private static async Task<byte[]?> ComputeSha256Async(string path, CancellationToken ct)
        {
            await using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 81920, useAsync: true);
            using var sha = SHA256.Create();
            return await sha.ComputeHashAsync(fs, ct);
        }

        private static async Task<long> TryInsertBatchWithHashAsync(
            DbConnection conn, DbTransaction tx, string path,
            byte[]? fileHash, long fileSize, DateTime fileStamp, CancellationToken ct)
        {
            // ถ้าตาราง/คอลัมน์มีครบ จะ insert ได้
            var sql = @"
INSERT INTO dbo.SAPItemBatches
    (FileName, FileHash, FileSize, FileStamp, Status)
OUTPUT INSERTED.BatchId
VALUES
    (@FileName, @FileHash, @FileSize, @FileStamp, 0);";

            return await conn.ExecuteScalarAsync<long>(new CommandDefinition(
                sql,
                new
                {
                    FileName = StripProcessingSuffix( Path.GetFileName(path)),
                    FileHash = (object?)fileHash ?? DBNull.Value,
                    FileSize = fileSize,
                    FileStamp = fileStamp
                },
                tx, cancellationToken: ct));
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
