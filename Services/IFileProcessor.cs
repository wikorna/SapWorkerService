using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SapWorkerService.Services
{
    /// <summary>
    /// สัญญาสำหรับคลาสที่ประมวลผลไฟล์ชนิดต่าง ๆ (Item, Forecast, PO)
    /// </summary>
    public interface IFileProcessor
    {
        /// <summary>
        /// ตรวจสอบว่า processor นี้สามารถประมวลผลไฟล์นี้ได้หรือไม่
        /// </summary>
        /// <param name="fileName">ชื่อไฟล์ (ไม่รวม path)</param>
        bool CanProcess(string fileName);

        /// <summary>
        /// ประมวลผลไฟล์ (อ่าน, เขียน DB ฯลฯ)
        /// </summary>
        /// <param name="path">Full path ของไฟล์</param>
        /// <param name="ct">CancellationToken จาก BackgroundService</param>
        Task ProcessAsync(string path, CancellationToken ct);
    }
}
