const {spawn} = require('child_process');

const nodes = [
    {id: '1', port: 3001},
    {id: '2', port: 3002},
    {id: '3', port: 3003}
];

console.log('Inciando nodos distribuidos...');

function startNode(node, retryCount = 0) {
    const maxRetries = 3;

    console.log(`Iniciando Nodo ${node.id} en puerto ${node.port}...`);

    const child = spawn('node', [path.join(__dirname, 'nodes', 'node1', 'app.js'), node.id, node.port], {
        stdio: 'inherit',
        shell: true,
        cwd: __dirname
    });

    child.on('error', (error) => {
        console.error(`Error inciando Nodo ${node.id}:`, error.message);

        if (retryCount < maxRetries) {
            console.log(`Reintentando Nodo ${node.id} (intento ${retryCount + 1}/${maxRetries})...`);

            setTimeout(() => startNode(node, retryCount +1), 2000);
        } else {
            console.error(`No se pudo inciar Nodo ${node.id} despues de ${maxRetries} intentos`);
        }
    });

    child.on('exit', (code) => {
        if (code !== 0) {
            console.error(`Nodo ${node.id} Terminó con código:`, code);
        } else {
            console.log(`Nodo ${node.id} terminó normalmente`)
        }
    });

    return child;
}

// Iniciar todos lod nodos con delay entre ellos
nodes.forEach((node, index) => {
    setTimeout(() => {
        startNode(node);
    }, index * 1000); // Delay de un segundo entre cada nodo
});

console.log('URLs de los nodos:');

nodes.forEach(node => {
    console.log(`     Nodo ${node.id}: http://localhost:${node.port}`);
});

console.log('Los nodos se están incializando...');
console.log('Usa Ctrl + C para detener todos los nodos\n');