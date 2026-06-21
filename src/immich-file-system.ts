import { VirtualFileSystem } from "./virtual-file-system";
import axios from 'axios';
import FormData from 'form-data';
import crypto from 'crypto';
import { config } from './config';
import fs from 'fs';
import tmp from 'tmp';
import { Readable } from 'stream';
import { pipeline } from 'stream/promises';
import { DateTime } from 'luxon';
import isValidFilename from 'valid-filename'; //Achtung, nicht auf v4.0.0 updaten. Ab da wird commjs projekt nicht mehr unterstützt, es geht dann nur noch als ES module.


// JSON-basiertes VirtualFileSystem-Backend
export class ImmichFileSystem implements VirtualFileSystem {

    private immichAccessToken: string = '';
    private albumsCache: ImmichAlbum[] = [];
    private uploadQueue: Array<{ filename: string; tmpFile: tmp.FileResult }> = [];

    async login(username: string, password: string): Promise<void> {
        const loginResp = await this.immichRequest({
            method: 'POST',
            endpoint: 'auth/login',
            data: JSON.stringify({
                email: username,
                password: password,
            }),
            logAction: 'Login'
        });

        // Store the access token
        this.immichAccessToken = loginResp.accessToken;
    }
    async logout(): Promise<void> {
        await this.immichRequest({
            method: 'POST',
            endpoint: 'auth/logout',
            logAction: 'Logout'
        });
    }

    async setAttributes(filename: string, mtime: number): Promise<void> {
        // This method is called when the SFTP client sends a SETSTAT command
        // after uploading a file. SETSTAT is used to set file attributes like
        // modification time. FolderSync (Android) sends SETSTAT after CLOSE,
        // which triggers the actual upload to Immich.
        //
        // NOTE: iOS clients do NOT send SETSTAT — they only send OPEN, WRITE,
        // CLOSE. For those clients, the upload is triggered directly from
        // writeFile() (called by the CLOSE handler). This method is therefore
        // only needed for clients that send SETSTAT but the upload hasn't
        // happened yet (i.e. the file is still in the uploadQueue).

        // Check if the file is still waiting in the upload queue.
        // If writeFile() already triggered the upload (iOS path), the file
        // will no longer be in the queue and we can skip this entirely.
        const fileEntry = this.uploadQueue.find(f => f.filename === filename);
        if (!fileEntry) {
            // Already uploaded via writeFile() — nothing to do here.
            console.log(`SETSTAT: '${filename}' already uploaded, skipping.`);
            return;
        }

        // File is still in queue (FolderSync path) — upload it now with the
        // correct mtime provided by the client's SETSTAT command.
        await this.uploadFileFromQueue(filename, mtime);
    }

    async listFiles(currentDir: string): Promise<Array<{ name: string; isDir: boolean; size: number; mtime: number }>> {
        try {
            if (currentDir == "/") {

                //Get all albums from Immich API
                this.albumsCache = await this.fetchAlbums();

                //Map albums to the expected format
                return this.albumsCache.map((album) => ({
                    name: album.albumName,
                    isDir: true,
                    size: 0,
                    mtime: 0,
                }));
            }
            else {
                // Get album and fetch assets
                const album = await this.getAlbumFromCache(currentDir, false);
                await this.fetchAssetsForAlbum(album);

                // Map assets to the expected format
                return (album.assets ?? []).map((asset) => ({
                    name: asset.originalFileName,
                    isDir: false,
                    size: asset.fileSizeInByte,
                    mtime: new Date(asset.fileModifiedAt).getTime() / 1000, // Convert to seconds
                }));
            }
        }
        catch (error) {
            console.error("Error fetching albums:", error);
            throw error;
        }
    }
    async readFile(filename: string): Promise<tmp.FileResult> {
        //todo refactor this: Stream not Buffer, Check and refresh cache

        // Get the asset from the cache
        const asset = await this.getAssetFromCache(filename, false);

        // Fetch the original file as a buffer
        const responseStream: Readable = await this.immichRequest({
            method: 'GET',
            endpoint: `assets/${asset.id}/original`,
            logAction: 'Download asset',
            respAsStream: true
        });

        //Open tmp file stream
        const tmpFile = tmp.fileSync();
        const writeStream = fs.createWriteStream(tmpFile.name);

        //Write the immich stream to the tmp file
        await pipeline(responseStream, writeStream);
        return tmpFile;
    }

    async writeFile(filename: string, tmpFile: tmp.FileResult): Promise<void> {
        // This is called by the CLOSE handler in sftp-server.ts when the SFTP
        // client closes a file handle that had data written to it (writeTmpFile != null).
        //
        // ORIGINAL BEHAVIOUR:
        //   writeFile() only added the file to uploadQueue.
        //   The actual upload to Immich happened later in setAttributes() when the
        //   client sent a SETSTAT command. FolderSync (Android) always sends SETSTAT,
        //   so it worked. iOS clients never send SETSTAT — so the upload never happened.
        //
        // FIX:
        //   We now trigger the upload directly here on CLOSE, using the file's
        //   current modification time (Date.now()) as a fallback timestamp.
        //   If the client later sends SETSTAT with a more accurate mtime, setAttributes()
        //   will detect the file is no longer in the queue and skip the re-upload.
        //   This means all SFTP clients work regardless of whether they send SETSTAT.

        // Add to queue first (needed by uploadFileFromQueue)
        this.uploadQueue.push({ filename, tmpFile });

        // Use current time as mtime fallback (seconds since epoch).
        // If the client sends SETSTAT afterwards, it will be a no-op.
        const mtimeFallback = Math.floor(Date.now() / 1000);

        console.log(`CLOSE triggered upload for: '${filename}' (mtime fallback: ${mtimeFallback})`);
        await this.uploadFileFromQueue(filename, mtimeFallback);
    }

    // uploadFileFromQueue: the shared upload logic used by both writeFile() and setAttributes().
    // Reads the file from the uploadQueue, checksums it, uploads to Immich, and adds to album.
    private async uploadFileFromQueue(filename: string, mtime: number): Promise<void> {

        // Get the file entry from the upload queue
        const fileEntry = this.uploadQueue.find(f => f.filename === filename);
        if (!fileEntry) {
            throw new Error(`File not found in upload queue: ${filename}`);
        }

        // Remove from queue immediately to prevent double-upload
        this.uploadQueue = this.uploadQueue.filter(f => f.filename !== filename);

        // Get the album from the cache
        const album = await this.getAlbumFromCache(filename, false);

        // Calculate SHA-1 checksum of the buffer
        const hash = crypto.createHash('sha1');
        await pipeline(fs.createReadStream(fileEntry.tmpFile.name), hash);
        const checksum = hash.digest('base64');

        // Check if the asset already exists using bulk-upload-check
        const bulkCheckResponse = await this.immichRequest({
            method: 'POST',
            endpoint: 'assets/bulk-upload-check',
            data: JSON.stringify({
                assets: [
                    {
                        checksum: checksum,
                        id: filename,
                    }
                ]
            }),
            logAction: 'Bulk upload check'
        });

        // Parse response
        const result = bulkCheckResponse.results[0];
        const action = result.action;
        let assetId = result.assetId;
        const isTrashed = result.isTrashed;
        const reason = result.reason;
        console.log(`Bulk check result for '${filename}': action=${action}, assetId=${assetId}, isTrashed=${isTrashed}, reason=${reason}`);

        // If the asset doesn't exist, upload it
        if (action == "accept") {

            // Prepare form data
            const data = new FormData();
            const isoWithOffset = DateTime.fromSeconds(mtime, { zone: config.TZ }).toISO();
            data.append('fileModifiedAt', isoWithOffset);
            data.append('fileCreatedAt', isoWithOffset);
            data.append('deviceAssetId', filename); // Use fileName as deviceAssetId
            data.append('deviceId', 'immich-sftp-server');
            data.append('albumId', album.id);

            // Add stream from tmp file
            const readStream = fs.createReadStream(fileEntry.tmpFile.name);
            data.append('assetData', readStream, { filename: filename });

            // Send the upload request to Immich
            const uploadResponse = await this.immichRequest({
                method: 'POST',
                endpoint: 'assets',
                data: data,
                logAction: 'Upload asset'
            });

            // Close tmp file after successful upload
            fileEntry.tmpFile.removeCallback();

            // Get the new asset id
            assetId = uploadResponse.id;
        }

        //Restore the asset if it is in the trash
        if (action == "reject" && isTrashed == true) {

            //Remove the trashed asset from other albums, in case it has some
            const assigedAlbums = await this.fetchAlbumsForAssetId(assetId);
            if (assigedAlbums && assigedAlbums.length > 0) {
                for (const assigedAlbum of assigedAlbums) {
                    await this.removeAssetFromAlbum(assigedAlbum, assetId);
                }
            }

            //Restore the asset from the trash
            await this.immichRequest({
                method: 'POST',
                endpoint: 'trash/restore/assets',
                data: JSON.stringify({ ids: [assetId] }),
                logAction: 'Restore asset'
            });
        }

        // Add the new asset to the album
        await this.immichRequest({
            method: 'PUT',
            endpoint: `albums/${album.id}/assets`,
            data: JSON.stringify({
                ids: [assetId]
            }),
            logAction: 'Add asset to album'
        });
    }

    async stat(filename: string): Promise<{ isDir: boolean; size: number; mtime: number; } | null> {
        // Determine if the path is a directory (album) or a file (asset)
        const pathInfo = this.extractPathInfo(filename);

        if (pathInfo.fileName === null) {
            // It's a directory (album)
            const album = await this.getAlbumOrNullFromCache(filename, true);
            if (album) {
                return {
                    isDir: true,
                    size: 0,    // Albums don't have a size
                    mtime: 0,   // Albums don't have a modification time
                };
            }
            return null; // Album not found

        } else {
            // It's a file (asset)
            const asset = await this.getAssetOrNullFromCache(filename, true);
            if (asset) {
                return {
                    isDir: false,
                    size: asset.fileSizeInByte,
                    mtime: new Date(asset.fileModifiedAt).getTime() / 1000, // Convert to seconds
                };
            }
            // Asset not found
            return null;
        }
    }
    async rename(oldName: string, newName: string): Promise<void> {
        // Check if the file exists in the upload queue
        const fileIndex = this.uploadQueue.findIndex(f => f.filename === oldName);

        //rename
        if (fileIndex !== -1) {
            this.uploadQueue[fileIndex].filename = newName;
            return; // Renaming in the upload queue is successful
        }

        //File not found
        throw new Error("Rename not support for Immich backend. Expect for tmp files (files that have been upload with OPEN, WRITE, CLOSE, but not jet sent to Immich in SETSTAT).");
    }
    async remove(filename: string): Promise<void> {

        // Check if the path is a file, not a directory
        const pathInfo = this.extractPathInfo(filename);

        //Check if it is an album
        if (pathInfo.albumName != null && pathInfo.fileName == null) {
            const album = await this.getAlbumFromCache(filename, false);
            await this.fetchAssetsForAlbum(album);

            //Delete all assets in the album
            for (const asset of album.assets ?? []) {
                await this.deleteAsset(album, asset);
            }

            // Delete the album itself
            await this.immichRequest({
                method: 'DELETE',
                endpoint: `albums/${album.id}`,
                logAction: 'Delete album'
            });

        }

        // Check if the path is a file (asset)
        if (pathInfo.albumName != null && pathInfo.fileName != null) {
            // Get the album and asset from the cache
            const album = await this.getAlbumFromCache(filename, false);
            const asset = await this.getAssetFromCache(filename, false);

            await this.deleteAsset(album, asset);
        }
    }
    async mkdir(path: string): Promise<void> {
        // Only allow creation of folders at level 1 (e.g., "/MyAlbum")
        const cleanedPath = path.replace(/^\/+|\/+$/g, ""); // Remove leading and trailing slashes
        if (cleanedPath.includes("/")) {
            throw new Error("Only top-level folders (albums) can be created.");
        }

        // Create a new album in Immich
        const response = await this.immichRequest({
            method: 'POST',
            endpoint: 'albums',
            data: JSON.stringify({ albumName: cleanedPath }),
            logAction: 'Create album'
        });
    }

    //Find albums and assets    
    private async fetchAlbums(): Promise<ImmichAlbum[]> {
        const response = await this.immichRequest({
            method: 'GET',
            endpoint: 'albums',
            logAction: 'All own albums',
            skipResponseLog: true,
        });

        return this.filterAlbums(response);
    }
    private async fetchAlbumsForAssetId(assetId: string): Promise<ImmichAlbum[]> {
        const response = await this.immichRequest({
            method: 'GET',
            endpoint: `albums?assetId=${assetId}`,
            logAction: 'Albums for assetId',
            skipResponseLog: true,
        });

        return this.filterAlbums(response);
    }
    private filterAlbums(response: any) {
        const albums: ImmichAlbum[] = response.map((item: any): ImmichAlbum => ({
            id: item.id,
            albumName: item.albumName,
            description: item.description,
        }));

        let filteredAlbums = albums.filter(album => !album.description?.includes('#nosync'));
        filteredAlbums = filteredAlbums.filter(album => isValidFilename(album.albumName));

        const seenNames = new Set<string>();
        filteredAlbums = filteredAlbums.filter(album => {
            const lowerName = album.albumName.toLowerCase();
            if (seenNames.has(lowerName)) return false;
            seenNames.add(lowerName);
            return true;
        });

        return filteredAlbums;
    }

    private async fetchAssetsForAlbum(album: ImmichAlbum): Promise<void> {
        const response = await this.immichRequest({
            method: 'GET',
            endpoint: `albums/${album.id}`,
            logAction: 'Assets in album',
            skipResponseLog: true,
        });

        album.assets = response.assets.map((asset: any): ImmichAsset => {
            if (!asset.exifInfo?.fileSizeInByte) {
                console.warn(`Asset ${asset.originalFileName} (${asset.id}) has no exifInfo.fileSizeInByte, using 0 as fallback.`);
            }
            return {
                id: asset.id,
                originalFileName: asset.originalFileName,
                fileCreatedAt: asset.fileCreatedAt,
                fileModifiedAt: asset.fileModifiedAt,
                fileSizeInByte: asset.exifInfo?.fileSizeInByte ?? 0,
                isTrashed: asset.isTrashed,
            }
        });
    }
    private extractPathInfo(filePath: string): { albumName: string; fileName: string | null } {
        const cleanedPath = filePath.replace(/^\/+|\/+$/g, "");
        const parts = cleanedPath.split('/').filter(Boolean);

        if (parts.length === 1) {
            return { albumName: parts[0], fileName: null };
        } else if (parts.length === 2) {
            return { albumName: parts[0], fileName: parts[1] };
        } else {
            throw new Error(`Ungültiger Pfad: "${filePath}" – Erwartet 1 oder 2 Segmente.`);
        }
    }
    private async getAlbumFromCache(filename: string, refreshCache: boolean): Promise<ImmichAlbum> {
        const album = await this.getAlbumOrNullFromCache(filename, refreshCache);
        if (!album) {
            throw new Error(`Album not found for filename: ${filename}`);
        }
        return album;
    }
    private async getAlbumOrNullFromCache(filename: string, refreshCache: boolean): Promise<ImmichAlbum | null> {
        if (this.albumsCache.length === 0 || refreshCache) {
            this.albumsCache = await this.fetchAlbums();
        }
        const folderName = this.extractPathInfo(filename).albumName;
        return this.albumsCache.find(a => a.albumName === folderName) || null;
    }
    private async getAssetFromCache(filename: string, refreshAssetsForThisAlbum: boolean): Promise<ImmichAsset> {
        const asset = await this.getAssetOrNullFromCache(filename, refreshAssetsForThisAlbum);
        if (asset) return asset;
        throw new Error(`Asset not found for filename: ${filename}`);
    }
    private async getAssetOrNullFromCache(filename: string, refreshAssetsForThisAlbum: boolean): Promise<ImmichAsset | null> {
        const album = await this.getAlbumOrNullFromCache(filename, false);
        if (!album) return null;

        if ((album.assets?.length ?? 0) === 0 || refreshAssetsForThisAlbum) {
            await this.fetchAssetsForAlbum(album);
        }

        const assetFileName = this.extractPathInfo(filename).fileName;
        return album.assets?.find(a => a.originalFileName === assetFileName) || null;
    }
    private async deleteAsset(album: ImmichAlbum, asset: ImmichAsset): Promise<void> {
        const albumsForAsset = await this.fetchAlbumsForAssetId(asset.id);

        if (albumsForAsset && albumsForAsset.length > 1) {
            await this.removeAssetFromAlbum(album, asset.id);
        } else {
            await this.immichRequest({
                method: 'DELETE',
                endpoint: 'assets',
                data: JSON.stringify({ ids: [asset.id] }),
                logAction: 'Delete asset'
            });
        }
    }
    private async removeAssetFromAlbum(album: ImmichAlbum, assetId: string): Promise<void> {
        await this.immichRequest({
            method: 'DELETE',
            endpoint: `albums/${album.id}/assets`,
            data: JSON.stringify({ ids: [assetId] }),
            logAction: 'Remove asset from album'
        });
    }

    private readonly baseUrl = config.immichHost.replace(/\/+$/, '');
    private async immichRequest({ method, endpoint, data, logAction, respAsStream = false, skipResponseLog = false }: { method: 'GET' | 'POST' | 'PUT' | 'DELETE', endpoint: string, data?: any, logAction: string, respAsStream?: boolean, skipResponseLog?: boolean }): Promise<any> {
        try {
            console.log(`Sending (${logAction}): ${method} /api/${endpoint}`, this.filterLogData(data));

            const isDownload = method === 'GET' && endpoint.startsWith('assets/') && endpoint.endsWith('/original');

            const response = await axios.request({
                method: method,
                url: `${this.baseUrl}/api/${endpoint}`,
                headers: {
                    ...(isDownload ? {} : { 'Accept': 'application/json' }),
                    'User-Agent': 'ImmichSFTP (Linux)',
                    'Authorization': `Bearer ${this.immichAccessToken}`,
                    ...(data instanceof FormData ? data.getHeaders?.() : { 'Content-Type': 'application/json' }),
                },
                data: data ?? undefined,
                responseType: respAsStream ? 'stream' : (isDownload ? 'arraybuffer' : 'json'),
            });

            if (skipResponseLog == true) {
                console.log(`Received (${logAction}):`, response.status, '[Data skipped]');
            } else {
                console.log(`Received (${logAction}):`, response.status, this.filterLogData(response.data));
            }
            return response.data;
        } catch (restoreError) {
            if (axios.isAxiosError(restoreError)) {
                console.error(`Axios error (${logAction}):`, restoreError.response?.data || restoreError.message);
            } else {
                console.error(`Unknown error during http request (${logAction}):`, restoreError);
            }
            throw restoreError;
        }
    }

    private filterLogData(data: any): any {
        if (Buffer.isBuffer(data)) return '[Binary Data]';
        if (data instanceof Blob) return '[Blob]';
        if (data instanceof FormData) return '[FormData]';
        if (typeof data === 'string' && /[^\x00-\x7F]/.test(data)) return '[Non-ASCII Text]';
        return data;
    }
}



//Data Classes
interface ImmichAlbum {
    id: string;
    albumName: string;
    description: string;
    assets?: ImmichAsset[];
}

interface ImmichAsset {
    id: string;
    originalFileName: string;
    fileCreatedAt: string;
    fileModifiedAt: string;
    fileSizeInByte: number;
    isTrashed: boolean;
}