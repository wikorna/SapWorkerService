using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SapWorkerService.Services
{
    public class FileProcessorOptions
    {
        public string Inbound { get; set; } = ""; // D:\Apps\Inbound
        public string Archive { get; set; } = "";
        public string Error { get; set; } = "";
        public string FilePattern { get; set; } = "*.CSV";
        public int PollSeconds { get; set; } = 5;
    }
    public class PurchaseOrderProcessorOptions
    {
        public HeaderNormalizationOptions HeaderNormalization { get; set; } = new();
        public string DuplicatePolicy { get; set; } = "Skip";
        public bool EnableMergeLock { get; set; } = true;
    }

    public class HeaderNormalizationOptions
    {
        public string[] RemoveChars { get; set; } = [" ", ".", "_", "-"];
        public bool ToLower { get; set; } = true;
    }

}
