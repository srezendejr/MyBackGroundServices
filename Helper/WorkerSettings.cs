using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace MyBackGroundServices.Helper
{
    public class WorkerSettings
    {
        public ProducerSettings Producer { get; set; } = new();
        public ConsumerSettings Consumer { get; set; } = new();

        public class ProducerSettings
        {
            public int IntervalMs { get; set; } = 2000; // valor padrão
        }

        public class ConsumerSettings
        {
            public int PollingIntervalMs { get; set; } = 500; // valor padrão
        }
    }
}
