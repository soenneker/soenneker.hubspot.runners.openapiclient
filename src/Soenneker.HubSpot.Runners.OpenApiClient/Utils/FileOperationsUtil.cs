using Microsoft.Extensions.Logging;
using Microsoft.OpenApi;
using Soenneker.Extensions.String;
using Soenneker.Extensions.ValueTask;
using Soenneker.Kiota.Util.Abstract;
using Soenneker.Git.Util.Abstract;
using Soenneker.HubSpot.Runners.OpenApiClient.Utils.Abstract;
using Soenneker.OpenApi.Fixer.Abstract;
using Soenneker.OpenApi.Merger.Abstract;
using Soenneker.Utils.Directory.Abstract;
using Soenneker.Utils.Dotnet.Abstract;
using Soenneker.Utils.Environment;
using Soenneker.Utils.File.Abstract;
using Soenneker.Utils.File.Download.Abstract;
using Soenneker.Utils.Process.Abstract;
using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.HubSpot.Runners.OpenApiClient.Utils;

public sealed class FileOperationsUtil : IFileOperationsUtil
{
    private static readonly Action<ILogger, string, Exception?> _fileDeleted =
        LoggerMessage.Define<string>(LogLevel.Information, default, "Deleted file: {FilePath}");
    private static readonly Action<ILogger, string, Exception?> _directoryDeleted =
        LoggerMessage.Define<string>(LogLevel.Information, default, "Deleted empty directory: {DirectoryPath}");

    private readonly ILogger<FileOperationsUtil> _logger;
    private readonly IGitUtil _gitUtil;
    private readonly IDotnetUtil _dotnetUtil;
    private readonly IProcessUtil _processUtil;
    private readonly IKiotaUtil _kiotaUtil;
    private readonly IOpenApiFixer _openApiFixer;
    private readonly IOpenApiMerger _openApiMerger;
    private readonly IFileUtil _fileUtil;
    private readonly IDirectoryUtil _directoryUtil;
    private readonly IFileDownloadUtil _fileDownloadUtil;

    public FileOperationsUtil(ILogger<FileOperationsUtil> logger, IGitUtil gitUtil, IDotnetUtil dotnetUtil, IProcessUtil processUtil, IOpenApiMerger openApiMerger, IFileUtil fileUtil, IDirectoryUtil directoryUtil, IFileDownloadUtil fileDownloadUtil, IKiotaUtil kiotaUtil, IOpenApiFixer openApiFixer)
    {
        _logger = logger;
        _gitUtil = gitUtil;
        _dotnetUtil = dotnetUtil;
        _processUtil = processUtil;
        _kiotaUtil = kiotaUtil;
        _openApiFixer = openApiFixer;
        _openApiMerger = openApiMerger;
        _fileUtil = fileUtil;
        _directoryUtil = directoryUtil;
        _fileDownloadUtil = fileDownloadUtil;
    }

    public async ValueTask Process(CancellationToken cancellationToken = default)
    {
        string gitDirectory = await _gitUtil.CloneToTempDirectory($"https://github.com/soenneker/{Constants.Library.ToLowerInvariantFast()}",
            cancellationToken: cancellationToken);

        string tempDir = await _directoryUtil.CreateTempDirectory(cancellationToken);
        string zipFilePath = Path.Combine(tempDir, "main.zip");

        await _fileDownloadUtil.Download("https://github.com/HubSpot/HubSpot-public-api-spec-collection/archive/refs/heads/main.zip", zipFilePath,
            cancellationToken: cancellationToken);

        string specsDir = Path.Combine(tempDir, "main");

        await ZipFile.ExtractToDirectoryAsync(zipFilePath, specsDir, cancellationToken);

        string publicApiSpecsDirectory = Path.Combine(specsDir, "HubSpot-public-api-spec-collection-main", "PublicApiSpecs");

        if (!await _directoryUtil.Exists(publicApiSpecsDirectory, cancellationToken))
            throw new DirectoryNotFoundException($"PublicApiSpecs directory does not exist at {publicApiSpecsDirectory}");

        string targetFilePath = Path.Combine(gitDirectory, "merged.json");
        string fixedFilePath = Path.Combine(gitDirectory, "fixed.json");

        await _fileUtil.DeleteIfExists(targetFilePath, cancellationToken: cancellationToken);
        await _fileUtil.DeleteIfExists(fixedFilePath, cancellationToken: cancellationToken);

        var documents = new Dictionary<string, JsonObject>(StringComparer.OrdinalIgnoreCase);
        List<SpecCandidate> latestSpecCandidates = await GetLatestSpecCandidates(publicApiSpecsDirectory, documents, cancellationToken).ConfigureAwait(false);

        if (latestSpecCandidates.Count == 0)
            throw new InvalidOperationException("No valid HubSpot OpenAPI specs were found.");

        await PreferOwnedSharedOperations(latestSpecCandidates, documents, cancellationToken).ConfigureAwait(false);

        var mergeInputs = new List<(string prefix, string filePath)>(latestSpecCandidates.Count);

        foreach (SpecCandidate candidate in latestSpecCandidates)
        {
            string mergePrefix = GetMergePrefix(candidate, documents[candidate.CategoryKey]);
            documents.Remove(candidate.CategoryKey);
            await _openApiFixer.Fix(candidate.FilePath, candidate.FilePath, cancellationToken).NoSync();
            mergeInputs.Add((mergePrefix, candidate.FilePath));
        }

        _logger.LogInformation("Selected {Count} latest HubSpot category specs. Merging with IOpenApiMerger...", mergeInputs.Count);

        OpenApiDocument mergedOpenApiDocument = await _openApiMerger.MergeOpenApis(mergeInputs, cancellationToken).ConfigureAwait(false);
        string mergedOpenApiJson = _openApiMerger.ToJson(mergedOpenApiDocument);

        await _fileUtil.Write(targetFilePath, mergedOpenApiJson, true, cancellationToken).ConfigureAwait(false);

        await _kiotaUtil.EnsureInstalled(cancellationToken);
        await _openApiFixer.Fix(targetFilePath, fixedFilePath, cancellationToken)
                           .NoSync();

        string srcDirectory = Path.Combine(gitDirectory, "src", Constants.Library);

        await DeleteAllExceptCsproj(srcDirectory, cancellationToken);

        await _kiotaUtil.Generate(fixedFilePath, "HubSpotOpenApiClient", Constants.Library, gitDirectory, cancellationToken).NoSync();
        await _openApiFixer.SanitizeGeneratedEnumMembers(srcDirectory, cancellationToken).NoSync();

        await BuildAndPush(gitDirectory, cancellationToken)
            .NoSync();
    }

    private async ValueTask<List<SpecCandidate>> GetLatestSpecCandidates(string publicApiSpecsDirectory, Dictionary<string, JsonObject> documents, CancellationToken cancellationToken)
    {
        List<string> allFiles = await _directoryUtil.GetFilesByExtension(publicApiSpecsDirectory, "", true, cancellationToken);
        var candidateByCategory = new Dictionary<string, SpecCandidate>(StringComparer.OrdinalIgnoreCase);

        foreach (string file in allFiles)
        {
            if (!file.EndsWith(".json", StringComparison.OrdinalIgnoreCase))
                continue;

            if (!TryParseSpecMetadata(file, publicApiSpecsDirectory, out string categoryKey, out SpecVersion version, out int rollout))
                continue;

            if (candidateByCategory.TryGetValue(categoryKey, out SpecCandidate? existing))
            {
                int comparison = version.CompareTo(existing.Version);
                if (comparison < 0 || (comparison == 0 && rollout <= existing.Rollout))
                    continue;
            }

            JsonObject? document = await ReadSpec(file, cancellationToken).ConfigureAwait(false);
            if (document is null)
                continue;

            documents[categoryKey] = document;
            candidateByCategory[categoryKey] = new SpecCandidate(categoryKey, file, version, rollout);
        }

        List<SpecCandidate> selected = candidateByCategory.Values.OrderBy(c => c.CategoryKey)
                                                          .ToList();

        _logger.LogInformation("Selected {Count} latest category specs out of {Total} files", selected.Count, allFiles.Count);

        return selected;
    }

    private async ValueTask PreferOwnedSharedOperations(List<SpecCandidate> candidates, Dictionary<string, JsonObject> documents,
        CancellationToken cancellationToken)
    {
        var routes = new RouteIndex(documents);
        foreach (SpecCandidate candidate in candidates)
        {
            JsonObject document = documents[candidate.CategoryKey];
            int removed = RemoveSharedOperations(candidate.CategoryKey, document, routes);
            routes.Invalidate(candidate.CategoryKey);
            if (removed == 0)
                continue;

            await _fileUtil.WriteAtomically(candidate.FilePath,
                (stream, token) => new ValueTask(JsonSerializer.SerializeAsync(stream, document, SpecificationJsonContext.Default.JsonObject, token)),
                log: false, cancellationToken: cancellationToken);
            _logger.LogInformation("Using owning category specs for {Count} shared operations repeated in {Category}", removed, candidate.CategoryKey);
        }
    }

    internal static int RemoveSharedOperations(string category, JsonObject document, IReadOnlyDictionary<string, JsonObject> documents) =>
        RemoveSharedOperations(category, document, new RouteIndex(documents));

    private static int RemoveSharedOperations(string category, JsonObject document, RouteIndex routes)
    {
        if (document["paths"] is not JsonObject paths)
            return 0;

        int removed = 0;
        for (int i = paths.Count - 1; i >= 0; i--)
        {
            (string path, JsonNode? node) = paths.GetAt(i);
            // HubSpot repeats generic endpoints in object-specific specs, sometimes with conflicting
            // schemas or authorization. Prefer the dedicated API's definition only when it supplies that operation.
            string? owner = path.StartsWith("/crm/objects/", StringComparison.Ordinal)
                ? path.Contains("/associations/", StringComparison.Ordinal) ? "CRM/Associations" : "CRM/Objects"
                : path.StartsWith("/crm/associations/", StringComparison.Ordinal)
                    ? path.Contains("/definitions/", StringComparison.Ordinal) ? "CRM/Associations Schema" : "CRM/Associations"
                : path.StartsWith("/crm/extensions/calling/", StringComparison.Ordinal) ? "CRM/Calling Extensions"
                : null;

            if (owner == null || node is not JsonObject pathItem)
                continue;

            string template = RouteIndex.Template(path);
            if (owner == "CRM/Objects" && !routes.Contains(owner, template) && routes.Contains("CRM/Custom Objects", template))
                owner = "CRM/Custom Objects";

            if (owner.Equals(category, StringComparison.OrdinalIgnoreCase) || !routes.TryGetMethods(owner, template, out int mask))
                continue;

            bool any = false;
            for (int method = 0; method < RouteIndex.Methods.Length; method++)
            {
                string name = RouteIndex.Methods[method];
                if ((mask & (1 << method)) != 0 && pathItem.Remove(name))
                    removed++;
                else if (pathItem[name] is JsonObject)
                    any = true;
            }

            if (!any)
                paths.RemoveAt(i);
        }

        return removed;
    }

    private async ValueTask<JsonObject?> ReadSpec(string filePath, CancellationToken cancellationToken)
    {
        try
        {
            await using FileStream stream = _fileUtil.OpenRead(filePath, log: false);
            int first = stream.ReadByte();
            stream.Position = 0;
            JsonNode? node = first is 0xff or 0xfe or 0
                ? JsonNode.Parse(await _fileUtil.Read(filePath, log: false, cancellationToken))
                : await JsonNode.ParseAsync(stream, cancellationToken: cancellationToken);

            return node is JsonObject root && root["openapi"] is JsonValue && root["paths"] is JsonObject ? root : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogDebug(ex, "Skipping unreadable or invalid JSON file: {FilePath}", filePath);
            return null;
        }
    }

    internal static bool TryParseSpecMetadata(string filePath, string publicApiSpecsDirectory, out string categoryKey, out SpecVersion version,
        out int rollout, DateOnly? effectiveDate = null)
    {
        categoryKey = "";
        version = default;
        rollout = 0;

        string relative = Path.GetRelativePath(publicApiSpecsDirectory, filePath);

        string[] segments = relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries);

        int rolloutsIndex = Array.FindIndex(segments, s => s.Equals("Rollouts", StringComparison.OrdinalIgnoreCase));

        if (rolloutsIndex < 1 || rolloutsIndex + 2 >= segments.Length)
            return false;

        if (!int.TryParse(segments[rolloutsIndex + 1], out rollout))
            return false;

        string versionSegment = segments[rolloutsIndex + 2];
        if (!SpecVersion.TryParse(versionSegment, effectiveDate ?? DateOnly.FromDateTime(DateTime.UtcNow), out version))
            return false;

        categoryKey = string.Join("/", segments.Take(rolloutsIndex));
        return !string.IsNullOrWhiteSpace(categoryKey);
    }

    private string GetMergePrefix(SpecCandidate candidate, JsonObject spec)
    {
        if (spec["paths"] is JsonObject paths)
        {
            foreach ((string pathKey, _) in paths)
            {
                string? mergePrefix = TryGetTopLevelPathSegment(pathKey);

                if (!string.IsNullOrWhiteSpace(mergePrefix))
                    return mergePrefix;
            }
        }

        string fallbackPrefix = NormalizePathPrefix(candidate.CategoryKey);

        _logger.LogWarning("Falling back to category-derived merge prefix '{MergePrefix}' for {FilePath}", fallbackPrefix, candidate.FilePath);

        return fallbackPrefix;
    }

    private static string? TryGetTopLevelPathSegment(string path)
    {
        if (string.IsNullOrWhiteSpace(path))
            return null;

        ReadOnlySpan<char> segment = path.AsSpan().TrimStart('/');
        int end = segment.IndexOf('/');
        if (end >= 0)
            segment = segment[..end];

        return segment.IsEmpty ? null : segment.ToString();
    }

    private static string NormalizePathPrefix(string input)
    {
        ReadOnlySpan<char> segment = input.AsSpan().TrimStart("/\\");
        int end = segment.IndexOfAny('/', '\\');
        if (end >= 0)
            segment = segment[..end];

        while (!segment.IsEmpty && !char.IsLetterOrDigit(segment[0]))
            segment = segment[1..];
        while (!segment.IsEmpty && !char.IsLetterOrDigit(segment[^1]))
            segment = segment[..^1];

        if (segment.IsEmpty)
            return "spec";

        return string.Create(segment.Length, segment, static (output, source) =>
        {
            for (int i = 0; i < source.Length; i++)
                output[i] = char.IsLetterOrDigit(source[i]) ? char.ToLowerInvariant(source[i]) : '-';
        });
    }

    /// <summary>
    /// Deletes all except csproj.
    /// </summary>
    /// <param name="directoryPath">The directory path.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async ValueTask DeleteAllExceptCsproj(string directoryPath, CancellationToken cancellationToken = default)
    {
        if (!(await _directoryUtil.Exists(directoryPath, cancellationToken)))
        {
            _logger.LogWarning("Directory does not exist: {DirectoryPath}", directoryPath);
            return;
        }

        try
        {
            // Delete all files except .csproj
            List<string> files = await _directoryUtil.GetFilesByExtension(directoryPath, "", true, cancellationToken);
            foreach (string file in files)
            {
                if (!file.EndsWith(".csproj", StringComparison.OrdinalIgnoreCase))
                {
                    try
                    {
                        await _fileUtil.Delete(file, ignoreMissing: true, log: false, cancellationToken);
                        _fileDeleted(_logger, file, null);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to delete file: {FilePath}", file);
                    }
                }
            }

            // Delete all empty subdirectories
            List<string> dirs = await _directoryUtil.GetAllDirectoriesRecursively(directoryPath, cancellationToken);
            // Process children before parents without allocating LINQ sorting buffers.
            dirs.Sort(static (left, right) => right.Length.CompareTo(left.Length));
            foreach (string dir in dirs)
            {
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (!System.IO.Directory.EnumerateFileSystemEntries(dir).Any())
                    {
                        await _directoryUtil.Delete(dir, cancellationToken);
                        _directoryDeleted(_logger, dir, null);
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to delete directory: {DirectoryPath}", dir);
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "An error occurred while cleaning the directory: {DirectoryPath}", directoryPath);
        }
    }

    private async ValueTask BuildAndPush(string gitDirectory, CancellationToken cancellationToken)
    {
        string projFilePath = Path.Combine(gitDirectory, "src", Constants.Library, $"{Constants.Library}.csproj");

        await _dotnetUtil.Restore(projFilePath, cancellationToken: cancellationToken);

        bool successful = await _dotnetUtil.Build(projFilePath, true, "Release", false, cancellationToken: cancellationToken);

        if (!successful)
        {
            _logger.LogError("Build was not successful, exiting...");
            return;
        }

        string gitHubToken = EnvironmentUtil.GetVariableStrict("GH__TOKEN");

        string name = EnvironmentUtil.GetVariableStrict("GIT__NAME");
        string email = EnvironmentUtil.GetVariableStrict("GIT__EMAIL");

        await _gitUtil.CommitAndPush(gitDirectory, $"Update {Constants.Library}", gitHubToken, name, email, cancellationToken);
    }

    private sealed record SpecCandidate(string CategoryKey, string FilePath, SpecVersion Version, int Rollout);

    internal readonly record struct SpecVersion(int Value, string Segment) : IComparable<SpecVersion>
    {
        public int CompareTo(SpecVersion other) => Value.CompareTo(other.Value);

        internal static bool TryParse(string segment, DateOnly effectiveDate, out SpecVersion version)
        {
            version = default;

            if (!DateOnly.TryParseExact(segment + "-01", "yyyy-MM-dd", out DateOnly releaseMonth))
                return false;

            var effectiveMonth = new DateOnly(effectiveDate.Year, effectiveDate.Month, 1);
            if (releaseMonth > effectiveMonth)
                return false;

            version = new SpecVersion((releaseMonth.Year * 100) + releaseMonth.Month, segment);
            return true;
        }
    }
}
