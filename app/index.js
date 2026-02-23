const express = require('express');
const { Pool } = require('pg');
const Cursor = require('pg-cursor');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { stringify } = require('csv-stringify');
const { v4: uuidv4 } = require('uuid');

const app = express();
const PORT = process.env.API_PORT || 8080;
const EXPORT_DIR = process.env.EXPORT_STORAGE_PATH || '/app/exports';

// Ensure export directory exists
if (!fs.existsSync(EXPORT_DIR)) {
    fs.mkdirSync(EXPORT_DIR, { recursive: true });
}

const pool = new Pool({
    host: process.env.DB_HOST,
    port: process.env.DB_PORT,
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
    database: process.env.DB_NAME,
});

// In-memory job state (Use Redis in a real distributed system)
const jobs = new Map();

// --- Background Worker Logic ---
async function runExportJob(exportId, queryParams) {
    const filePath = path.join(EXPORT_DIR, `export_${exportId}.csv`);
    const job = jobs.get(exportId);
    job.status = 'processing';

    let client;
    try {
        client = await pool.connect();

        // 1. Build Query
        let whereClauses = [];
        let values = [];
        let valueIdx = 1;

        if (queryParams.country_code) {
            whereClauses.push(`country_code = $${valueIdx++}`);
            values.push(queryParams.country_code);
        }
        if (queryParams.subscription_tier) {
            whereClauses.push(`subscription_tier = $${valueIdx++}`);
            values.push(queryParams.subscription_tier);
        }
        if (queryParams.min_ltv) {
            whereClauses.push(`lifetime_value >= $${valueIdx++}`);
            values.push(queryParams.min_ltv);
        }

        const whereString = whereClauses.length > 0 ? `WHERE ${whereClauses.join(' AND ')}` : '';
        const countQuery = `SELECT COUNT(*) FROM users ${whereString}`;
        
        // Get total rows for progress tracking
        const { rows: countRows } = await client.query(countQuery, values);
        job.progress.totalRows = parseInt(countRows[0].count, 10);

        // 2. Setup Cursor & Streams
        const dataQuery = `SELECT * FROM users ${whereString}`;
        const cursor = client.query(new Cursor(dataQuery, values));
        
        const writeStream = fs.createWriteStream(filePath);
        
        const csvOptions = {
            header: true,
            delimiter: queryParams.delimiter || ',',
            quote: queryParams.quoteChar || '"'
        };
        if (queryParams.columns) {
            csvOptions.columns = queryParams.columns.split(',');
        }
        
        const stringifier = stringify(csvOptions);
        stringifier.pipe(writeStream);

        let isDone = false;

        // 3. Process in chunks
        while (!isDone) {
            if (job.status === 'cancelled') {
                break; // Stop processing if cancelled
            }

            const rows = await new Promise((resolve, reject) => {
                cursor.read(1000, (err, rows) => {
                    if (err) reject(err);
                    else resolve(rows);
                });
            });

            if (rows.length === 0) {
                isDone = true;
            } else {
                for (const row of rows) {
                    const canContinue = stringifier.write(row);
                    if (!canContinue) {
                        // Backpressure: wait for stream to drain
                        await new Promise(resolve => stringifier.once('drain', resolve));
                    }
                }
                job.progress.processedRows += rows.length;
                job.progress.percentage = Math.floor((job.progress.processedRows / job.progress.totalRows) * 100) || 0;
            }
        }

        stringifier.end();
        await new Promise(resolve => writeStream.on('finish', resolve));

        if (job.status !== 'cancelled') {
            job.status = 'completed';
            job.completedAt = new Date().toISOString();
        }

    } catch (err) {
        console.error(`Job ${exportId} failed:`, err);
        job.status = 'failed';
        job.error = err.message;
    } finally {
        if (client) {
            client.release();
        }
        // Cleanup if failed or cancelled
        if (job.status === 'failed' || job.status === 'cancelled') {
            if (fs.existsSync(filePath)) {
                fs.unlinkSync(filePath);
            }
        }
    }
}

// --- API Endpoints ---

app.get('/health', (req, res) => {
    res.status(200).json({ status: 'ok' });
});

app.post('/exports/csv', (req, res) => {
    const exportId = uuidv4();
    jobs.set(exportId, {
        exportId,
        status: 'pending',
        progress: { totalRows: 0, processedRows: 0, percentage: 0 },
        error: null,
        createdAt: new Date().toISOString(),
        completedAt: null
    });

    // Start background job without awaiting it
    runExportJob(exportId, req.query);

    res.status(202).json({ exportId, status: 'pending' });
});

app.get('/exports/:exportId/status', (req, res) => {
    const job = jobs.get(req.params.exportId);
    if (!job) return res.status(404).json({ error: 'Job not found' });
    res.status(200).json(job);
});

app.get('/exports/:exportId/download', (req, res) => {
    const job = jobs.get(req.params.exportId);
    
    if (!job) return res.status(404).json({ error: 'Job not found' });
    if (job.status !== 'completed') return res.status(425).json({ error: 'Export not ready' });

    const filePath = path.join(EXPORT_DIR, `export_${req.params.exportId}.csv`);
    if (!fs.existsSync(filePath)) return res.status(404).json({ error: 'File not found on disk' });

    const stat = fs.statSync(filePath);
    const fileSize = stat.size;
    const range = req.headers.range;
    const acceptEncoding = req.headers['accept-encoding'] || '';

    res.setHeader('Content-Type', 'text/csv');
    res.setHeader('Content-Disposition', `attachment; filename="export_${req.params.exportId}.csv"`);
    res.setHeader('Accept-Ranges', 'bytes');

    if (acceptEncoding.includes('gzip')) {
        // Gzip compression requested
        res.setHeader('Content-Encoding', 'gzip');
        const readStream = fs.createReadStream(filePath);
        readStream.pipe(zlib.createGzip()).pipe(res);
        return;
    }

    if (range) {
        // Resumable download handling
        const parts = range.replace(/bytes=/, "").split("-");
        const start = parseInt(parts[0], 10);
        const end = parts[1] ? parseInt(parts[1], 10) : fileSize - 1;
        const chunksize = (end - start) + 1;
        
        const file = fs.createReadStream(filePath, { start, end });
        res.writeHead(206, {
            'Content-Range': `bytes ${start}-${end}/${fileSize}`,
            'Content-Length': chunksize,
        });
        file.pipe(res);
    } else {
        // Standard full file download
        res.setHeader('Content-Length', fileSize);
        fs.createReadStream(filePath).pipe(res);
    }
});

app.delete('/exports/:exportId', (req, res) => {
    const job = jobs.get(req.params.exportId);
    if (!job) return res.status(404).json({ error: 'Job not found' });

    if (job.status === 'pending' || job.status === 'processing') {
        job.status = 'cancelled';
        res.status(204).send();
    } else {
        res.status(400).json({ error: 'Cannot cancel a completed or failed job' });
    }
});

app.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
});