using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SapWorkerService.Services
{
    public interface IFileRouter
    {
        IFileProcessor? Resolve(string fileName);
    }

    /// <summary>
    /// ตัว Router ใช้เลือก Processor ให้ตรงกับชนิดไฟล์
    /// </summary>
    public class FileRouter(IEnumerable<IFileProcessor> processors) : IFileRouter
    {
        public IFileProcessor? Resolve(string fileName)
        {
            return processors.FirstOrDefault(p => p.CanProcess(fileName));
        }
    }
}
