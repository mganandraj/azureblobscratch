using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using Azure.Storage.Sas;
using System.Text;

class Program
{
    static async Task Main()
    {
        string inputVideoPath = "C:\\media\\video\\moving_bars.mp4";

        var connectionString = Environment.GetEnvironmentVariable("AZURE_STORAGE_CONNECTION_STRING")!;
        string containerName = "container1";
        string blobName = "image.png"; 

        var container = new BlobContainerClient(connectionString, containerName);
        await container.CreateIfNotExistsAsync(PublicAccessType.None);

        var append = container.GetAppendBlobClient(blobName);

        if (await append.ExistsAsync())
        {
            await container.DeleteBlobIfExistsAsync(blobName);
        }

        if (!await append.ExistsAsync())
        {
            await append.CreateAsync(new AppendBlobCreateOptions
            {
                HttpHeaders = new BlobHttpHeaders { ContentType = "application/octet-stream" },
                Metadata = new Dictionary<string, string>
                {
                    ["origName"] = Path.GetFileName(inputVideoPath),
                    ["origLength"] = new FileInfo(inputVideoPath).Length.ToString()
                }
            });
        }
        else
        {
            throw new Exception("Append blob already exists.");
        }

        var svc = new BlobServiceClient(connectionString);
        var acctName = svc.AccountName;
        var acctKey = (await svc.GetAccountInfoAsync()).Value; 

        var readSasUri = append.GenerateSasUri(
            permissions: BlobSasPermissions.Read,
            expiresOn: DateTimeOffset.UtcNow.AddMinutes(30));
        Console.WriteLine($"Reader SAS URL:\n{readSasUri}");

        if(readSasUri == null)
        {
            Console.WriteLine("Failed to generate SAS URI.");
            return;
        }

        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

        string outVideoPath = Path.Combine(Path.GetDirectoryName(inputVideoPath)!, Path.GetFileNameWithoutExtension(inputVideoPath) + ".out" + Path.GetExtension(inputVideoPath));

        var readerTask = RunReaderTailAsync(readSasUri, outVideoPath, cts.Token);

        Console.WriteLine("Reader started. Press Ctrl+C to stop.");

        Console.WriteLine($"Writing chunks from {inputVideoPath} to append blob '{blobName}'...");
        await WriteFileInTenChunksAsync(append, inputVideoPath, cts.Token);

        Console.WriteLine("All chunks appended. Sealing blob...");
        await append.SealAsync(cancellationToken: cts.Token);

        await readerTask;

        Console.WriteLine($"Reader finished. Output written to: {outVideoPath}");
    }

    static async Task WriteFileInTenChunksAsync(AppendBlobClient append, string filePath, CancellationToken ct)
    {
        byte[] all = await File.ReadAllBytesAsync(filePath, ct);
        int parts = 10;
        int chunkSize = (all.Length + parts - 1) / parts;

        int offset = 0;
        for (int i = 0; i < parts && offset < all.Length; i++)
        {
            int len = Math.Min(chunkSize, all.Length - offset);
            using var ms = new MemoryStream(all, offset, len, writable: false);
            await append.AppendBlockAsync(ms, cancellationToken: ct);
            Console.WriteLine($"Appended chunk {i + 1}/{parts} ({len} bytes)");
            offset += len;

            await Task.Delay(5000);
        }
    }

    static async Task RunReaderTailAsync(Uri readOnlySasBlobUri, String outVideoPath, CancellationToken ct)
    {
        var blob = new BlobClient(readOnlySasBlobUri);
        
        await using var outStream = new FileStream(outVideoPath, FileMode.Create, FileAccess.Write, FileShare.Read);

        long pos = 0;
        while (!ct.IsCancellationRequested)
        {
            BlobProperties props;
            try
            {
                props = await blob.GetPropertiesAsync(null, ct);
            }
            catch (RequestFailedException ex) when (ex.Status == 404)
            {
                await Task.Delay(500, ct);
                continue;
            }

            var len = props.ContentLength;
            if (len > pos)
            {
                var range = new HttpRange(pos); // from pos to end
                var dl = await blob.DownloadStreamingAsync(new BlobDownloadOptions { Range = range }, ct);

                try
                {
                    await dl.Value.Content.CopyToAsync(outStream, ct);       // binary-safe
                    await outStream.FlushAsync(ct);

                    Console.WriteLine($"Reader received {len - pos} bytes");
                    pos = len;
                }
                finally
                {
                    dl.GetRawResponse().Dispose();
                }
            }

            if (props.IsSealed == true) break;

            await Task.Delay(300, ct);
        }
    }
}