import zmq from "zeromq";
import { randomBytes } from "crypto";
import { encode, decode } from "@msgpack/msgpack";

const brokerUrl = "tcp://broker:5555";
const botId = `bot-${randomBytes(4).toString('hex')}`;

let lamportTime = 0;

const makeRequest = async (serviceName, payload) => {
    // Lógica do relógio
    lamportTime++;

    const message = {
        service: serviceName,
        data: {
            ...payload,
            clock: lamportTime
        }
    };
    
    const encodedMessage = encode(message);
    await clientSocket.send(encodedMessage);
    
    const [rawReply] = await clientSocket.receive();
    const reply = decode(rawReply);
    
    const serverClock = reply.data?.clock || 0;
    lamportTime = Math.max(lamportTime, serverClock) + 1;

    return reply.data;
};

const startBotLoop = async () => {
    // Login
    try {
        await makeRequest("login", {
            user: botId,
            timestamp: Math.floor(Date.now() / 1000)
        });
        console.log(`Bot ${botId} fez login.`);
    } catch (e) {
        console.error("Erro no login do bot:", e);
        return;
    }

    // Loop Principal
    while (true) {
        try {
            const channelListReply = await makeRequest("channels", {
                timestamp: Math.floor(Date.now() / 1000)
            });
            
            const availableChannels = channelListReply.users || []; 
            let selectedChannel = "geral"; 
            
            if (availableChannels.length > 0) {
                selectedChannel = availableChannels[Math.floor(Math.random() * availableChannels.length)];
            } else {
                await makeRequest("channel", {
                    channel: selectedChannel,
                    timestamp: Math.floor(Date.now() / 1000)
                });
                console.log(`Bot criou o canal padrão '${selectedChannel}'`);
            }

            console.log(`Bot ${botId} publicando 10 mensagens no canal '${selectedChannel}'...`);
            
            // Envio de 10 mensagens
            for (let i = 0; i < 10; i++) {
                const chatContent = `Mensagem aleatória ${i} de ${botId}`;
                await makeRequest("publish", {
                    user: botId,
                    channel: selectedChannel,
                    message: chatContent,
                    timestamp: Math.floor(Date.now() / 1000)
                });
                await new Promise(resolve => setTimeout(resolve, 100)); 
            }
            
            console.log("Publicação concluída. Aguardando 5 segundos.");
            await new Promise(resolve => setTimeout(resolve, 5000));

        } catch (e) {
            console.error(`Bot ${botId} encontrou um erro no loop:`, e);
            await new Promise(resolve => setTimeout(resolve, 10000));
        }
    }
};

// Sockets
const clientSocket = new zmq.Request();
clientSocket.connect(brokerUrl);

// Handler de encerramento
process.on('SIGINT', () => {
    console.log('Encerrando sockets...');
    clientSocket.close();
    process.exit();
});

console.log(`Bot ${botId} MessagePack iniciado.`);

// Inicia o processo
startBotLoop();