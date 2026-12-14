using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Soenneker.HubSpot.Runners.OpenApiClient.Utils;

internal sealed class RouteIndex(IReadOnlyDictionary<string, JsonObject> documents)
{
    internal static readonly string[] Methods = ["get", "put", "post", "delete", "patch", "options", "head", "trace"];
    private readonly Dictionary<string, Dictionary<string, int>> _owners = new(StringComparer.OrdinalIgnoreCase);

    internal static string Template(string path) => path.Contains('{') ? Regex.Replace(path, @"\{[^{}]+\}", "{}") : path;

    internal void Invalidate(string category) => _owners.Remove(category);

    internal bool Contains(string category, string template) => GetRoutes(category).ContainsKey(template);

    internal bool TryGetMethods(string category, string template, out int mask) =>
        GetRoutes(category).TryGetValue(template, out mask) && mask >= 0;

    private Dictionary<string, int> GetRoutes(string category)
    {
        if (_owners.TryGetValue(category, out var routes))
            return routes;

        routes = new Dictionary<string, int>(StringComparer.Ordinal);
        _owners.Add(category, routes);
        if (!documents.TryGetValue(category, out JsonObject? document) || document["paths"] is not JsonObject paths)
            return routes;

        foreach ((string path, JsonNode? node) in paths)
        {
            // Distinguish a declared template without a path object from a path with zero methods.
            string template = Template(path);
            if (node is not JsonObject item)
            {
                routes.TryAdd(template, -1);
                continue;
            }

            int mask = Math.Max(0, routes.GetValueOrDefault(template));
            for (int i = 0; i < Methods.Length; i++)
                if (item[Methods[i]] is JsonObject)
                    mask |= 1 << i;
            routes[template] = mask;
        }

        return routes;
    }
}
