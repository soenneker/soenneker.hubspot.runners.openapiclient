using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace Soenneker.HubSpot.Runners.OpenApiClient.Utils;

[JsonSourceGenerationOptions(WriteIndented = false)]
[JsonSerializable(typeof(JsonObject))]
internal partial class SpecificationJsonContext : JsonSerializerContext
{
}
