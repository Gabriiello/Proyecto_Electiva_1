const PouchDB = require('pouchdb');
const DB_CONFIG = require('../../shared/db-config');
const { json } = require('express');
const express = require('express');

class DistributedNode {
    constructor(nodeId, port) {
        this.nodeId = nodeId;
        this.port = port;
        this.localDB = null;
        this.remoteDB = null;
        this.init().catch(console.error);
    }

    async init() {
        try {

            console.log(`[Nodo ${this.nodeId}] Inicializando...`)

            // Base de datos local para este nodo
            this.localDB = new PouchDB(`node_${this.nodeId}_db`);
            console.log(`[Nodo ${this.nodeId}] Base de datos local creada`)

            // Conexión a CouchDB central
            this.remoteDB = new PouchDB(`${DB_CONFIG.couchdb.url}/${DB_CONFIG.couchdb.mainDb}`);
            console.log(`[Nodo ${this.nodeId}] Conectado a CouchDB remota`)

            await this.setupDatabase();
            await this.startSync();
            await this.startAPI();

            console.log(`Nodo ${this.nodeId} iniciado correctamente en el puerto ${this.port}`);
        } catch (error) {
            console.error(`[Nodo ${this.nodeId}] Error en inicialización:`, error)
        }
    }

    async setupDatabase() {
        try {
            const info = await this.remoteDB.info();
            console.log(`[Nodo ${this.nodeId}] Base dedatos remota existente:`, info.db_name);
        } catch (error) {
            if (error.status === 404) {
                console.log(`[Nodo ${this.nodeId}] Creando base de datos principal`);
            } else {
                console.error(`[Nodo ${this.nodeId}] Error verificando la base de datos:`, error);
            }
        }
    }

    async startSync() {
        console.log(`[Nodo ${this.nodeId}] Iniciando la sincronización...`)

        // Sincronización bidireccional
        this.syncHandler = this.localDB.sync(this.remoteDB, {
            live: true,
            retry: true,
            heartbeat: 10000
        })
        .on('change', (info) => {
            console.log(`[Nodo ${this.nodeId}] Cambio sincronizado:`, {
                direction: info.direction,
                docs: info.change.docs.length
            });
        })
        .on('paused', (info) => {
            console.log(`[Nodo ${this.nodeId}] Sincronización pausada`);
        })
        .on('active', (info) => {
            console.log(`[Nodo ${this.nodeId}] Sincronización activa`)
        })
        .on('error', (err) => {
            console.error(`[Nodo ${this.nodeId}] Error de sincronización:`, err);
        });
    }

    async startAPI() {
        
        return new Promise((resolve, reject) => {
            const app = express();
            app.use(express.json());

            // Middleware de loggin
            app.use((req, rest, next) => {
                console.log(`[Nodo ${this.nodeId}] ${req.method} ${req.path}`);
                next();
            });

            // API para este nodo especifico
            app.get('/status', (req, res) => {
                res.json({
                    nodeId: this.nodeId,
                    status: 'active',
                    port: this.port,
                    timestamp: new Date().toISOString()
                });
            });

            // Health check
            app.get('/health', async (req, res) => {
                try {
                    const localInfo = await this.localDB.info();
                    const remoteInfo = await this.remoteDB.info();

                    res.json({
                        healthy: true,
                        nodeId: this.nodeId,
                        localDB: localInfo,
                        remoteDB:remoteInfo
                    });
                } catch (error) {
                    res.status(500).json({
                        healthy: false,
                        error: error.message
                    });
                }
            });

            // Obtener todos los documentos
            app.get('/docs', async (req, res) => {
                try {
                    const result = await this.localDB.allDocs({
                        include_docs: true,
                        descending: true
                    });
                    res.json({
                        nodeId: this.nodeId,
                        total: result.total_rows,
                        documents: result.rows.map(row => row.doc)
                    });
                } catch (error) {
                    res.status(500).json({
                        error: err.message,
                        nodeId: this.nodeId
                    });
                }
            });

            // Insertar documento
            app.post(('/docs'), async (req, res) => {
                try {
                    const doc = {
                        _id: `doc_${Date.now()}_${this.nodeId}_${Math.random().toString(36).substr(2,9)}`,
                        ...req.body,
                        nodeId: this.nodeId,
                        createdAt: new Date().toISOString(),
                        timestamp: Date.now()
                    };

                    const result = await this.localDB.put(doc);
                    res.json({
                        success: true,
                        id: result.rev,
                        nodeId: this.nodeId
                    });
                } catch (error) {
                    res.status(500).json({
                        error: error.message,
                        nodeId: this.nodeId
                    });
                }
            });

            // Obtener documentos por nodo
            app.get('/docs/node/:nodeId', async (req, res) => {
                try {
                    // Usar Mango queries para buscar pot nodeId
                    const result = await this.localDB.find({
                        selector: {
                            nodeId: req.params.nodeId
                        },
                        sort: [{ 'timestamp': 'desc' }]
                    });
                    res.json({
                        nodeId: this.nodeId,
                        query: req.params.nodeId,
                        documents: result.docs
                    });
                } catch (error) {
                    res.status(500).json({ error: error.message });
                }
            });

            // Contador de documentos
            app.get('/stats', async (req, res) => {
                try {
                    const result = await this.localDB.allDocs({ include_docs: true });
                    const docs = result.rows.map(row => row.doc);

                    const stats = docs.reduce((acc, doc) => {
                        const nodeId = doc.nodeId || 'unknown';
                        acc[nodeId] = (acc[nodeId] || 0) + 1;
                        return acc;
                    }, {});

                    res.json({
                        nodeId: this.nodeId,
                        totalDocuments: docs.length,
                        documentsByNode: stats
                    });
                } catch (error) {
                    res.status(500).json({ error: error.message });
                }
            });

            const server = app.listen(this.port, () => {
                console.log(`[Node ${this.nodeId}] API escuchando en http://localhost:${this.port}`);

                resolve(server);
            });

            server.on('error', (error) => {
                console.error(`[Node ${this.nodeId}] Error inciando servidor:`, error);

                reject(error);
            });

        });
    }
}

// Iniciar nodo con parámetros de línea de comandos
const nodeId = process.argv[2] || '1';
const port = parseInt(process.argv[3]) ||  3001;

// Manejar cierre gracefull
process.on('SIGINT', () => {
    console.log(`[Nodo ${nodeId}] Cerrando...`);
    process.exit(0);
});

// Crear instancia del nodo
new DistributedNode(nodeId, port);