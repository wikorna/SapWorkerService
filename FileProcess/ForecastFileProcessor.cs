using System;
using System.Collections.Generic;
using System.Data;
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
using Microsoft.Extensions.Options;
using SapWorkerService.Services;

namespace SapWorkerService.FileProcess
{
    public class ForecastProcessorOptions
    {
        public int FirstHalfDay { get; set; } = 1;
        public int SecondHalfDay { get; set; } = 16;
        // ถ้าต้องการ logic ปีงบประมาณ เม.ย.-มี.ค. ค่อยเพิ่ม toggle ภายหลังได้
    }

    public class ForecastFileProcessor(
        IDbConnectionFactory db,
        ILogger<ForecastFileProcessor> log,
        IOptionsSnapshot<ForecastProcessorOptions> opt)
        : IFileProcessor
    {
        private readonly ForecastProcessorOptions _opt = opt.Value;

        // F79xxxx ... .csv (รองรับเคสทั่วไปของไฟล์ Forecast)
        private static readonly Regex
            NameRegex = new(@"^F\d+.*\.csv$", RegexOptions.IgnoreCase | RegexOptions.Compiled);

        public bool CanProcess(string fileName)
        {
            var name = Path.GetFileName(fileName);
            //return name.EndsWith(".CSV") && n.StartsWith("F");
            return NameRegex.IsMatch(name);
        }

        public async Task ProcessAsync(string path, CancellationToken ct)
        {
            log.LogInformation("Processing Forecast file: {Path}", path);

            // ---------- 0) เตรียมข้อมูลไฟล์ + hash กันซ้ำ ----------
            var fileInfo = new FileInfo(path);
            var fileHash = await ComputeSha256Async(path, ct); // 32 bytes
            var fileStamp = fileInfo.LastWriteTime;
            var fileSize = fileInfo.Length;

            // ---------- 1) อ่านไฟล์ CSV แบบ no-header ----------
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

                    // ใช้ count จาก parser ของแถวปัจจุบัน ป้องกันลูปไม่รู้จบ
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

            // ---------- 2) หาแถว S2/H1 + คอลัมน์เดือน ----------
            string[]? s2 =
                rows.FirstOrDefault(r => r.Length > 0 && r[0].Equals("S2", StringComparison.OrdinalIgnoreCase));
            string[]? h1 =
                rows.FirstOrDefault(r => r.Length > 0 && r[0].Equals("H1", StringComparison.OrdinalIgnoreCase));
            if (s2 is null || h1 is null)
                throw new InvalidOperationException("Invalid Forecast format: missing S2 or H1.");

            var monthCols = new List<(int index, int month, char half, string label)>();
            for (int i = 0; i < h1.Length; i++)
            {
                var label = h1[i]?.Trim();
                if (string.IsNullOrEmpty(label)) continue;

                if (label.EndsWith("A", StringComparison.OrdinalIgnoreCase) ||
                    label.EndsWith("B", StringComparison.OrdinalIgnoreCase))
                {
                    var half = char.ToUpperInvariant(label[^1]); // A/B
                    var monName = label[..^1]; // "Apr", "May", ...
                    int? month = TryParseMonth(monName);
                    if (month is not null)
                        monthCols.Add((i, month.Value, half, label));
                }
            }

            if (monthCols.Count == 0)
                throw new InvalidOperationException("No month A/B columns detected in H1.");

            // ---------- 3) ดึง meta จาก S2 ----------
            var meta = ParseMetaFromS2(s2!); // ถ้าชัวร์ว่าเจอ S2; ไม่งั้นเช็ค null ก่อน

            // ---------- 4) DB: จอง batch ก่อน (กันซ้ำด้วย FileHash) ----------
            await using var conn = db.Create();
            await conn.OpenAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);

            long batchId;
            try
            {
                // Status: 0=Pending, 1=Completed, 2=Failed
                batchId = await conn.ExecuteScalarAsync<long>(@"
INSERT INTO dbo.SAPForecastBatches
    (FileName, FileHash, FileSize, FileStamp, Status, MessageId, TransmissionDt, ForecastYear, ForecastDayNo, NumberOfItem)
OUTPUT INSERTED.BatchId
VALUES
    (@FileName, @FileHash, @FileSize, @FileStamp, 0, @MessageId, @TransmissionDt, @ForecastYear, @ForecastDayNo, @NumberOfItem);
",
                    new
                    {
                        FileName = StripProcessingSuffix(Path.GetFileName(path)),
                        FileHash = (object?)fileHash ?? DBNull.Value,
                        FileSize = fileSize,
                        FileStamp = fileStamp,
                        meta.MessageId,
                        meta.TransmissionDt,
                        meta.ForecastYear,
                        meta.ForecastDayNo,
                        meta.NumberOfItem
                    }, tx);
            }
            catch (Microsoft.Data.SqlClient.SqlException ex) when (ex.Number is 2601 or 2627)
            {
                // UNIQUE KEY violation -> ไฟล์ซ้ำ (hash ชน)
                log.LogInformation("Skip duplicate file by hash: {File}", path);
                await tx.RollbackAsync(ct);
                return;
            }

            try
            {
                // ---------- 5) Upsert รายแถว ----------
                const string upsert = """
                                      MERGE dbo.SAPForecastLines AS T
                                      USING (VALUES (@BatchId, @ItemNo, @Description, @UM, @Vendor, @Class, @Type, @PeriodDate, @PeriodHalf, @Quantity))
                                            AS S(BatchId, ItemNo, [Description], UM, Vendor, Class, [Type], PeriodDate, PeriodHalf, Quantity)
                                      ON (T.BatchId = S.BatchId AND T.ItemNo = S.ItemNo AND T.PeriodDate = S.PeriodDate AND T.PeriodHalf = S.PeriodHalf)
                                      WHEN MATCHED THEN UPDATE SET Quantity = S.Quantity
                                      WHEN NOT MATCHED THEN INSERT (BatchId, ItemNo, [Description], UM, Vendor, Class, [Type], PeriodDate, PeriodHalf, Quantity)
                                      VALUES (S.BatchId, S.ItemNo, S.[Description], S.UM, S.Vendor, S.Class, S.[Type], S.PeriodDate, S.PeriodHalf, S.Quantity);
                                      """;

                int rowCount = 0;

                foreach (var r in rows)
                {
                    ct.ThrowIfCancellationRequested();
                    if (r.Length == 0 || !r[0].Equals("D1", StringComparison.OrdinalIgnoreCase)) continue;

                    string itemNo = Safe(r, 1);
                    string desc = Safe(r, 2);
                    string um = Safe(r, 3);
                    string vendor = Safe(r, 4);
                    string cls = Safe(r, 5);
                    string typ = Safe(r, 6);

                    foreach (var (idx, month, half, _) in monthCols)
                    {
                        var qtyStr = Safe(r, idx);
                        if (string.IsNullOrWhiteSpace(qtyStr)) continue;

                        if (!int.TryParse(qtyStr, NumberStyles.Any, CultureInfo.InvariantCulture, out var qty) &&
                            !int.TryParse(qtyStr, out qty))
                        {
                            continue;
                        }

                        if (qty == 0) continue;

                        var day = (half == 'A') ? _opt.FirstHalfDay : _opt.SecondHalfDay;

                        // ถ้า meta.ForecastYear ไม่มี ให้ fallback เป็นปีปัจจุบัน (ตาม code เดิม)
                        int year = meta.ForecastYear ?? DateTime.Now.Year;

                        var periodDate = new DateTime(
                            year,
                            month,
                            Math.Min(day, DateTime.DaysInMonth(year, month))
                        );

                        await conn.ExecuteAsync(upsert, new
                        {
                            BatchId = batchId,
                            ItemNo = itemNo,
                            Description = desc,
                            UM = um,
                            Vendor = vendor,
                            Class = cls,
                            Type = typ,
                            PeriodDate = periodDate.Date,
                            PeriodHalf = half.ToString(),
                            Quantity = qty
                        }, tx);

                        rowCount++;
                    }
                }

                // สำเร็จ
                await conn.ExecuteAsync(
                    "UPDATE dbo.SAPForecastBatches SET Status = 1 WHERE BatchId = @BatchId;",
                    new { BatchId = batchId }, tx);

                await tx.CommitAsync(ct);
                log.LogInformation("Forecast file imported. BatchId={BatchId}, Rows={Rows}", batchId, rowCount);
            }
            catch (Exception ex)
            {
                // ล้มเหลว
                await conn.ExecuteAsync(
                    "UPDATE dbo.SAPForecastBatches SET Status = 2 WHERE BatchId = @BatchId;",
                    new { BatchId = batchId }, tx);

                await tx.RollbackAsync(ct);
                log.LogError(ex, "Import failed for file {Path}", path);
                throw;
            }
        }

        private static string Safe(string[] arr, int idx)
            => (idx >= 0 && idx < arr.Length) ? (arr[idx] ?? string.Empty).Trim() : string.Empty;

        private static int? TryParseMonth(string monAbbr)
        {
            // รองรับ Apr, May, Jun, ... , Mar (ENG 3 ตัว)
            var map = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["Jan"] = 1,
                ["Feb"] = 2,
                ["Mar"] = 3,
                ["Apr"] = 4,
                ["May"] = 5,
                ["Jun"] = 6,
                ["Jul"] = 7,
                ["Aug"] = 8,
                ["Sep"] = 9,
                ["Oct"] = 10,
                ["Nov"] = 11,
                ["Dec"] = 12
            };
            return map.TryGetValue(monAbbr, out var m) ? m : null;
        }

        private static async Task<byte[]> ComputeSha256Async(string path, CancellationToken ct)
        {
            await using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 81920,
                useAsync: true);
            using var sha = SHA256.Create();
            return await sha.ComputeHashAsync(fs, ct);
        }

        private static string StripProcessingSuffix(string name)
        {
            const string suffix = ".processing";
            return name.EndsWith(suffix, StringComparison.OrdinalIgnoreCase)
                ? name.Substring(0, name.Length - suffix.Length)
                : name;

        }
        //private static Dictionary<string, int> BuildHeaderIndex(string[] headerRow)
        //{
        //    var map = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        //    for (int i = 1; i < headerRow.Length; i++)
        //    {
        //        var key = (headerRow[i] ?? "").Trim();
        //        if (key.Length == 0) continue;
        //        map[NormalizeHeader(key)] = i;
        //    }
        //    return map;
        //}

        //private static string NormalizeHeader(string s) =>
        //    s.Replace(" ", "", StringComparison.Ordinal)
        //     .Replace(".", "", StringComparison.Ordinal)
        //     .ToLowerInvariant();

        //private static string GetByHeader(string[] row, Dictionary<string, int> idx, string header)
        //{
        //    var k = NormalizeHeader(header);
        //    return idx.TryGetValue(k, out var i) && i >= 0 && i < row.Length
        //        ? (row[i] ?? "").Trim()
        //        : "";
        //}

        //private static DateTime? ParseDateTime(string s)
        //{
        //    if (string.IsNullOrWhiteSpace(s)) return null;
        //    s = s.Trim();
        //    string[] fmts = {
        //"yyyy-MM-dd HH:mm:ss",
        //"yyyy-MM-ddTHH:mm:ss",
        //"dd/MM/yyyy HH:mm:ss",
        //"d/M/yyyy HH:mm:ss",
        //"dd/MM/yyyy",
        //"d/M/yyyy",
        //"yyyy-MM-dd"
        //};
        //    if (DateTime.TryParseExact(s, fmts, CultureInfo.InvariantCulture, DateTimeStyles.None, out var dt)) return dt;
        //    if (DateTime.TryParse(s, out var dt2)) return dt2;
        //    return null;
        //}

        public sealed record ForecastS2Meta(
    string? MessageId,
    DateTime? TransmissionDt,
    int? ForecastYear,
    int? ForecastDayNo,
    int? NumberOfItem);

        /// <summary>
        /// ดึงเมตาจากแถว S2 โดยตรง
        /// - ถ้ามี H2 ให้ส่งมาด้วยเพื่อ map ตาม header; ถ้าไม่มีจะใช้ position-based
        ///   รูปแบบคาดหวังเมื่อไม่มี H2: ["S2", MessageId, TransmissionDt, ForecastYear, ForecastDayNo, NumberOfItem, ...]
        /// </summary>
        public static ForecastS2Meta ParseMetaFromS2(string[] s2, string[]? h2 = null)
        {
            if (s2 is null || s2.Length == 0 || !IsRecType(s2[0], "S2"))
                return new ForecastS2Meta(null, null, null, null, null);

            // ถ้ามี H2 ให้ map ตามชื่อ header ก่อน (แม่นสุด)
            if (h2 is not null && h2.Length > 0 && IsRecType(h2[0], "H2"))
            {
                var idx = BuildHeaderIndex(h2);

                string? messageId = TrimToNull(Coalesce(
                    GetByHeader(s2, idx, "MessageId"),
                    GetByHeader(s2, idx, "Message ID"),
                    GetByHeader(s2, idx, "MSG_ID")));

                string? transmission = Coalesce(
                    GetByHeader(s2, idx, "TransmissionDt"),
                    GetByHeader(s2, idx, "Transmission Date"),
                    GetByHeader(s2, idx, "TxDate"),
                    GetByHeader(s2, idx, "TxDatetime"));

                string? yearStr = Coalesce(GetByHeader(s2, idx, "ForecastYear"), GetByHeader(s2, idx, "FY"));
                string? dayStr = Coalesce(GetByHeader(s2, idx, "ForecastDayNo"), GetByHeader(s2, idx, "ForecastDaiNo"), GetByHeader(s2, idx, "DayNo"));
                string? numStr = Coalesce(GetByHeader(s2, idx, "NumberOfItem"), GetByHeader(s2, idx, "ItemCount"));

                return new ForecastS2Meta(
                    messageId,
                    ParseDateTime(transmission),
                    ParseInt(yearStr),
                    ParseInt(dayStr),
                    ParseInt(numStr)
                );
            }

            // ไม่มี H2 → position-based (ตามสเปคของคุณ)
            const int IDX_TXDT = 2;
            const int IDX_MSGID = 3;
            const int IDX_NUMITEM = 4;
            const int IDX_YEAR = 5;
            const int IDX_DAYNO = 6;

            // กัน index เกินขอบ
            if (s2.Length <= Math.Max(IDX_DAYNO, Math.Max(IDX_YEAR, Math.Max(IDX_NUMITEM, Math.Max(IDX_MSGID, IDX_TXDT)))))
                return new ForecastS2Meta(null, null, null, null, null);

            string? At(int i) => (i >= 0 && i < s2.Length) ? s2[i]?.Trim() : null;

            return new ForecastS2Meta(
                TrimToNull(At(IDX_MSGID)),          // MessageId
                ParseDateTime(At(IDX_TXDT)),    // TransmissionDt
                ParseInt(At(IDX_YEAR)),           // ForecastYear
                ParseInt(At(IDX_DAYNO)),         // ForecastDayNo
                ParseInt(At(IDX_NUMITEM))         // NumberOfItem
            );
        }


        // ---------- helpers (ใช้ชุดเดิมของไฟล์ได้) ----------
        private static bool IsRecType(string? token, string type) =>
            !string.IsNullOrWhiteSpace(token) &&
            token.Trim().Equals(type, StringComparison.OrdinalIgnoreCase);

        private static string NormalizeHeader(string s) =>
            s.Replace(" ", "", StringComparison.Ordinal)
             .Replace(".", "", StringComparison.Ordinal)
             .Replace("_", "", StringComparison.Ordinal)
             .ToLowerInvariant();

        private static Dictionary<string, int> BuildHeaderIndex(string[] headerRow)
        {
            var map = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            for (int i = 1; i < headerRow.Length; i++)
            {
                var key = (headerRow[i] ?? string.Empty).Trim();
                if (key.Length == 0) continue;
                map[NormalizeHeader(key)] = i;
            }
            return map;
        }

        private static string? GetByHeader(string[] row, Dictionary<string, int> idx, string header)
        {
            var k = NormalizeHeader(header);
            if (!idx.TryGetValue(k, out var i)) return null;
            if (i < 0 || i >= row.Length) return null;
            return row[i]?.Trim();
        }

        private static string? Coalesce(params string?[] values) =>
            values.FirstOrDefault(v => !string.IsNullOrWhiteSpace(v));

        private static string? TrimToNull(string? s) =>
            string.IsNullOrWhiteSpace(s) ? null : s.Trim();

        private static int? ParseInt(string? s) =>
            int.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : null;

        private static DateTime? ParseDateTime(string? s)
        {
            if (string.IsNullOrWhiteSpace(s)) return null;
            s = s.Trim();

            string[] fmts =
            {
        "yyyy-MM-dd HH:mm:ss", "yyyy-MM-ddTHH:mm:ss", "yyyy/MM/dd HH:mm:ss",
        "dd/MM/yyyy HH:mm:ss", "d/M/yyyy HH:mm:ss",
        "dd/MM/yyyy", "d/M/yyyy",
        "MM/dd/yyyy HH:mm:ss", "M/d/yyyy HH:mm:ss",
        "MM/dd/yyyy", "M/d/yyyy",
        "yyyy-MM-dd", "yyyy/MM/dd"
    };

            if (DateTime.TryParseExact(s, fmts, CultureInfo.InvariantCulture, DateTimeStyles.None, out var dt))
                return dt;

            if (DateTime.TryParse(s, out var any))
                return any;

            return null;
        }
    }
}
