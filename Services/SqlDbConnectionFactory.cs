using System.Data.Common;                 // ✅ เพิ่ม
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration; // ✅ เพิ่ม

namespace SapWorkerService.Services
{
    public interface IDbConnectionFactory
    {
        DbConnection Create();            // ✅ เปลี่ยนเป็น DbConnection
    }

    public class SqlDbConnectionFactory(IConfiguration config) : IDbConnectionFactory
    {
        private readonly string _connStr = config.GetConnectionString("DefaultConnection")
                                           ?? throw new InvalidOperationException("Missing ConnectionStrings:DefaultConnection");

        public DbConnection Create() => new SqlConnection(_connStr);
    }
}