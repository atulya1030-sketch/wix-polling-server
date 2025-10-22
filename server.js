const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const fetch = require('node-fetch'); // Use node-fetch v2

const app = express();
const server = http.createServer(app); // Create an HTTP server for Express
const wss = new WebSocket.Server({ server }); // Attach WebSocket server

const port = process.env.PORT || 3000;

app.use(express.json());

// Store active connections and polling intervals
const clients = new Map(); // Stores WebSocket connections mapped by jobId
const intervals = new Map(); // Stores polling intervals mapped by jobId

// --- WebSocket Connection Handling ---
wss.on('connection', (ws) => {
    console.log('Client connected via WebSocket');

    // Store the connection temporarily until a jobId is assigned
    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);
            // Expecting a message like { type: 'register', jobId: '...' }
            if (data.type === 'register' && data.jobId) {
                console.log(`Registering WebSocket for jobId: ${data.jobId}`);
                clients.set(data.jobId, ws); // Associate WebSocket with jobId
                ws.jobId = data.jobId; // Store jobId on the connection itself for cleanup
            }
        } catch (e) {
            console.error('Failed to parse message or invalid message format:', message);
        }
    });

    ws.on('close', () => {
        console.log(`Client disconnected (JobId: ${ws.jobId})`);
        // Clean up if the client disconnects
        if (ws.jobId) {
            clearInterval(intervals.get(ws.jobId)); // Stop polling
            intervals.delete(ws.jobId);
            clients.delete(ws.jobId);
        }
    });

    ws.on('error', (error) => {
        console.error(`WebSocket error (JobId: ${ws.jobId}):`, error);
        // Clean up on error too
        if (ws.jobId) {
            clearInterval(intervals.get(ws.jobId));
            intervals.delete(ws.jobId);
            clients.delete(ws.jobId);
        }
    });
});

// --- HTTP Route to Start Polling ---
app.post('/start-polling', (req, res) => {
    const { jobId, checkUrl } = req.body; // Expect jobId and the n8n check URL

    if (!jobId || !checkUrl) {
        return res.status(400).send({ error: 'Missing jobId or checkUrl' });
    }
    if (intervals.has(jobId)) {
        return res.status(200).send({ message: 'Polling already started for this job' });
    }

    console.log(`Starting polling for jobId: ${jobId}, URL: ${checkUrl}`);

    // Start polling immediately and also store the interval
    const intervalId = setInterval(async () => {
        console.log(`[${jobId}] Checking status...`);
        try {
            const response = await fetch(checkUrl, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ jobId: jobId })
            });

            if (!response.ok) {
                throw new Error(`n8n check failed with status: ${response.status}`);
            }

            const result = await response.json();
            console.log(`[${jobId}] Received result:`, result);

            const wsClient = clients.get(jobId);

            // If job is done or an error occurred in n8n check
            if (result && result.status !== 'pending') {
                console.log(`[${jobId}] Job finished. Sending result via WebSocket.`);
                if (wsClient && wsClient.readyState === WebSocket.OPEN) {
                    wsClient.send(JSON.stringify({ type: 'result', data: result }));
                } else {
                    console.error(`[${jobId}] WebSocket client not found or not open.`);
                }
                // Stop polling for this job
                clearInterval(intervals.get(jobId));
                intervals.delete(jobId);
                clients.delete(jobId); // Clean up client connection reference
            } else {
                console.log(`[${jobId}] Job pending. Will check again.`);
                // Optionally send a 'pending' update back via WebSocket if needed
                // if (wsClient && wsClient.readyState === WebSocket.OPEN) {
                //     wsClient.send(JSON.stringify({ type: 'status', status: 'pending' }));
                // }
            }
        } catch (error) {
            console.error(`[${jobId}] Error during polling:`, error);
            const wsClient = clients.get(jobId);
            if (wsClient && wsClient.readyState === WebSocket.OPEN) {
                // Send error back to the client
                wsClient.send(JSON.stringify({ type: 'error', error: error.message }));
            }
            // Stop polling on error
            clearInterval(intervals.get(jobId));
            intervals.delete(jobId);
            clients.delete(jobId);
        }
    }, 5000); // Poll every 5 seconds

    intervals.set(jobId, intervalId); // Store the interval ID

    res.status(200).send({ message: "Polling started" });
});

// --- Basic HTTP route for testing ---
app.get('/', (req, res) => {
    res.send('Polling server is running!');
});

// --- Start the combined HTTP and WebSocket server ---
server.listen(port, () => {
    console.log(`Server listening on port ${port}`);
});