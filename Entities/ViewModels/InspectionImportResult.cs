using System.Collections.Generic;

namespace Entities.ViewModels
{
    public class InspectionImportResult
    {
        public List<string> Errors { get; set; } = new List<string>();
        public int Inserted { get; set; }
        public int Updated { get; set; }
        public List<string> InsertedPlates { get; set; } = new List<string>();
        public List<string> UpdatedPlates { get; set; } = new List<string>();
        public List<string> TouchedPlates { get; set; } = new List<string>();
        public bool IsValid => Errors.Count == 0;
    }
}
