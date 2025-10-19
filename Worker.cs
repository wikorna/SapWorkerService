// Worker.cs
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using SapWorkerService.Services;
using System.Diagnostics;

public class Worker(
    ILogger<Worker> log,
    IServiceScopeFactory scopeFactory,
    IOptions<FileProcessorOptions> opt)
    : BackgroundService
{
    private const string ProcessingSuffix = ".processing";
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan StableWindow = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan StableTimeout = TimeSpan.FromSeconds(15);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var cfg = opt.Value;
        Directory.CreateDirectory(cfg.Inbound);
        Directory.CreateDirectory(cfg.Archive);
        Directory.CreateDirectory(cfg.Error);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var scope = scopeFactory.CreateAsyncScope();
                var router = scope.ServiceProvider.GetRequiredService<IFileRouter>();

                // ใช้ EnumerateFiles เพื่อลด memory spike และเปิดทาง streaming
                foreach (var path in Directory.EnumerateFiles(cfg.Inbound, cfg.FilePattern))
                {
                    if (stoppingToken.IsCancellationRequested) break;

                    var fileName = Path.GetFileName(path);
                    var processor = router.Resolve(fileName);
                    if (processor is null)
                    {
                        log.LogWarning("No processor matched for {File}. Skipped.", fileName);
                        continue;
                    }

                    // 1) รอให้ไฟล์ "นิ่ง" กันกรณี copy ยังไม่จบ
                    if (!await WaitUntilStableAsync(path, StableWindow, StableTimeout, stoppingToken))
                    {
                        log.LogWarning("File not stable yet: {File}. Will retry next cycle.", fileName);
                        continue;
                    }

                    // 2) เปลี่ยนชื่อเป็น .processing (atomic mark)
                    var processingPath = MakeProcessingName(path);
                    if (!TryMove(path, processingPath, out var moveErr1))
                    {
                        log.LogWarning(moveErr1, "Skip file because cannot mark as processing: {File}", fileName);
                        continue;
                    }

                    var outName = Path.GetFileNameWithoutExtension(fileName); // เก็บชื่อเดิมสำหรับปลายทาง
                    var archiveDest = Path.Combine(cfg.Archive, fileName);
                    var errorDest = Path.Combine(cfg.Error, fileName);

                    try
                    {
                        // 3) ประมวลผลจากไฟล์ .processing เท่านั้น
                        await processor.ProcessAsync(processingPath, stoppingToken);

                        // 4) สำเร็จ ? ย้าย .processing ไป Archive (ชื่อเดิม)
                        SafeMove(processingPath, archiveDest);
                        log.LogInformation("Processed {File} with {Processor}.", fileName, processor.GetType().Name);
                    }
                    catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                    {
                        // เคสหยุดงาน: พยายามย้ายกลับไป Inbound เพื่อให้รอบหน้าเริ่มใหม่
                        var revert = Path.Combine(cfg.Inbound, fileName);
                        TryMove(processingPath, revert, out _);
                        throw;
                    }
                    catch (Exception ex)
                    {
                        log.LogError(ex, "Failed processing {File} with {Processor}.", fileName, processor.GetType().Name);

                        // 5) ล้มเหลว ? ย้ายเฉพาะ .processing ไป Error เท่านั้น
                        SafeMove(processingPath, errorDest);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                log.LogError(ex, "Worker loop error.");
            }

            await Task.Delay(PollInterval, stoppingToken);
        }
    }

    // ---------- helpers ----------

    private static string MakeProcessingName(string originalPath)
        => originalPath + ProcessingSuffix;

    private static bool TryMove(string src, string dest, out Exception? error)
    {
        try
        {
            // เผื่อปลายทางมีไฟล์ชื่อซ้ำ ? ลบทิ้งก่อน (หรือไปใช้ SafeMove แทนก็ได้)
            if (File.Exists(dest)) File.Delete(dest);
            File.Move(src, dest);
            error = null;
            return true;
        }
        catch (Exception ex)
        {
            error = ex;
            return false;
        }
    }

    /// <summary>
    /// ย้ายไฟล์แบบปลอดภัย: ถ้าปลายทางมีอยู่แล้ว ให้เติม timestamp เพื่อไม่ทับกัน
    /// </summary>
    private static void SafeMove(string src, string dest)
    {
        var dir = Path.GetDirectoryName(dest)!;
        Directory.CreateDirectory(dir);

        var finalDest = dest;
        if (File.Exists(finalDest))
        {
            var name = Path.GetFileNameWithoutExtension(dest);
            var ext = Path.GetExtension(dest);
            var stamp = DateTime.Now.ToString("yyyyMMdd_HHmmssfff");
            finalDest = Path.Combine(dir, $"{name}_{stamp}{ext}");
        }

        File.Move(src, finalDest);
    }

    /// <summary>
    /// รอจนขนาดไฟล์คงที่ภายในช่วง window ก่อนเริ่มประมวลผล (กันยัง copy ไม่เสร็จ)
    /// </summary>
    private static async Task<bool> WaitUntilStableAsync(string path, TimeSpan window, TimeSpan timeout, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        long last = -1;
        while (sw.Elapsed < timeout)
        {
            if (!File.Exists(path)) return false;
            long len;
            try
            {
                len = new FileInfo(path).Length;
            }
            catch (IOException)
            {
                // อาจโดนล็อคชั่วคราว
                await Task.Delay(window, ct);
                continue;
            }

            if (len == last) return true;
            last = len;
            await Task.Delay(window, ct);
        }
        return false;
    }
}
