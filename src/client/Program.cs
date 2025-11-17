using NetMQ;
using NetMQ.Sockets;
using MessagePack;
using System.Threading;
using System.Collections;

namespace client
{
    class Program
    {
        const string ReqAddress = "tcp://broker:5555";
        const string SubAddress = "tcp://proxy:5558";
        static string? username = null;

        // Sockets ZMQ
        static RequestSocket? reqSocket = null;
        static SubscriberSocket? subSocket = null;
        static NetMQPoller? poller = null;

        // Relógio lógico
        private static long logicalClock = 0;
        private static readonly object clockLock = new object();
        static object reqLock = new object();

        static long UpdateClock(long receivedClock)
        {
            lock (clockLock)
            {
                logicalClock = Math.Max(logicalClock, receivedClock) + 1;
                return logicalClock;
            }
        }

        static long IncrementAndGetClock()
        {
            lock (clockLock)
            {
                logicalClock++;
                return logicalClock;
            }
        }

        static Dictionary<string, object> SendRequest(string service, Dictionary<string, object> data)
        {
            data["clock"] = IncrementAndGetClock();
            
            var request = new Dictionary<string, object>
            {
                { "service", service },
                { "data", data }
            };

            var requestBytes = MessagePackSerializer.Serialize(request);
            var responseData = new Dictionary<string, object>();

            lock (reqLock)
            {
                if (reqSocket == null) return new Dictionary<string, object> {{"status", "erro"}};
                
                Console.WriteLine($"\n[Enviando REQ]: {service} (Clock: {data["clock"]})");
                reqSocket.SendFrame(requestBytes);
                
                var responseBytes = reqSocket.ReceiveFrameBytes();
                var response = MessagePackSerializer.Deserialize<Dictionary<string, object>>(responseBytes);

                if (response.ContainsKey("data") && response["data"] is IDictionary dataDict)
                {
                    if (dataDict.Contains("clock"))
                    {
                        UpdateClock(Convert.ToInt64(dataDict["clock"]));
                    }
                    
                    foreach (var key in dataDict.Keys)
                    {
                        if (key != null && dataDict[key] != null)
                        {
                            responseData[key.ToString()!] = dataDict[key]!;
                        }
                    }
                }
            }
            
            var responseJson = System.Text.Json.JsonSerializer.Serialize(responseData);
            Console.WriteLine($"[Resposta REP]: {responseJson}");
            return responseData;
        }

        // Thread de Recebimento
        static void ReceiverLoop()
        {
            if (subSocket == null || poller == null || username == null) return;
            subSocket.Subscribe(username);
            Console.WriteLine($"[Receptor] Inscrito no tópico: {username}");

            subSocket.ReceiveReady += (s, a) =>
            {
                var msg = a.Socket.ReceiveMultipartMessage();
                try
                {
                    var topic = msg[0].ConvertToString();
                    var message = MessagePackSerializer.Deserialize<Dictionary<string, object>>(msg[1].Buffer);

                    var receivedClock = message.ContainsKey("clock") ? Convert.ToInt64(message["clock"]) : 0;
                    UpdateClock(receivedClock);

                    var timestamp = message.ContainsKey("timestamp") ? Convert.ToInt64(message["timestamp"].ToString()) : 0;
                    var dt = DateTimeOffset.FromUnixTimeSeconds(timestamp).ToString("HH:mm:ss");

                    Console.Write("\r" + new string(' ', Console.WindowWidth - 1) + "\r");
                    
                    if (message.GetValueOrDefault("type")?.ToString() == "channel")
                    {
                        Console.WriteLine($"[{dt}][Canal: {topic}] {message["user"]}: {message["message"]} (Clock: {receivedClock})");
                    }
                    else if (message.GetValueOrDefault("type")?.ToString() == "private")
                    {
                        Console.WriteLine($"[{dt}][Privado de: {message["from"]}]: {message["message"]} (Clock: {receivedClock})");
                    }
                    
                    Console.Write("Escolha uma opção: ");
                }
                catch (Exception e)
                {
                    Console.WriteLine($"[Receptor] Erro ao processar mensagem: {e.Message}");
                }
            };

            poller.Run();
        }

        // Main
        public static void Main(string[] args)
        {
            Console.WriteLine("Cliente C# (MessagePack) v3.0 (Relógios) iniciando...");
            try
            {
                using (reqSocket = new RequestSocket(ReqAddress))
                using (subSocket = new SubscriberSocket(SubAddress))
                using (poller = new NetMQPoller { subSocket })
                {
                    while (string.IsNullOrEmpty(username))
                    {
                        Console.Write("Digite seu nome de usuário para login: ");
                        username = Console.ReadLine()?.Trim();
                    }

                    var loginData = new Dictionary<string, object>
                    {
                        { "user", username },
                        { "timestamp", DateTimeOffset.UtcNow.ToUnixTimeSeconds() }
                    };
                    var loginResponse = SendRequest("login", loginData);

                    if (loginResponse.GetValueOrDefault("status")?.ToString() != "sucesso")
                    {
                        Console.WriteLine($"Falha no login. Resposta: {System.Text.Json.JsonSerializer.Serialize(loginResponse)}");
                        return; 
                    }

                    Console.WriteLine($"Login de '{username}' realizado com sucesso.");

                    var receiverThread = new Thread(ReceiverLoop);
                    receiverThread.IsBackground = true;
                    receiverThread.Start();

                    while (true)
                    {
                        Console.WriteLine("\n--- Menu Principal ---");
                        Console.WriteLine("1. Listar usuários");
                        Console.WriteLine("2. Criar canal");
                        Console.WriteLine("3. Listar canais");
                        Console.WriteLine("4. Enviar Mensagem (Canal)");
                        Console.WriteLine("5. Enviar Mensagem (Usuário)");
                        Console.WriteLine("6. Inscrever-se em Canal");
                        Console.WriteLine("q. Sair");
                        Console.Write("Escolha uma opção: ");
                        
                        var choice = Console.ReadLine()?.Trim();
                        var data = new Dictionary<string, object> { { "timestamp", DateTimeOffset.UtcNow.ToUnixTimeSeconds() } };

                        switch (choice)
                        {
                            case "1": SendRequest("users", data); break;
                            case "2":
                                Console.Write("  Nome do novo canal: ");
                                var channelName = Console.ReadLine()?.Trim();
                                if (!string.IsNullOrEmpty(channelName))
                                    SendRequest("channel", new() { { "channel", channelName }, { "timestamp", DateTimeOffset.UtcNow.ToUnixTimeSeconds() } });
                                break;
                            case "3": SendRequest("channels", data); break;
                            case "4": 
                                Console.Write("  Nome do canal: ");
                                var pubChannel = Console.ReadLine()?.Trim();
                                Console.Write("  Mensagem: ");
                                var pubMsg = Console.ReadLine()?.Trim();
                                if (!string.IsNullOrEmpty(pubChannel) && !string.IsNullOrEmpty(pubMsg))
                                    SendRequest("publish", new() {
                                        { "user", username }, { "channel", pubChannel }, { "message", pubMsg }, { "timestamp", DateTimeOffset.UtcNow.ToUnixTimeSeconds() }
                                    });
                                break;
                            case "5": 
                                Console.Write("  Nome do usuário de destino: ");
                                var dstUser = Console.ReadLine()?.Trim();
                                Console.Write("  Mensagem: ");
                                var privMsg = Console.ReadLine()?.Trim();
                                if (!string.IsNullOrEmpty(dstUser) && !string.IsNullOrEmpty(privMsg))
                                    SendRequest("message", new() {
                                        { "src", username }, { "dst", dstUser }, { "message", privMsg }, { "timestamp", DateTimeOffset.UtcNow.ToUnixTimeSeconds() }
                                    });
                                break;
                            case "6": 
                                Console.Write("  Nome do canal para inscrever-se: ");
                                var subChannel = Console.ReadLine()?.Trim();
                                if (!string.IsNullOrEmpty(subChannel))
                                {
                                    subSocket.Subscribe(subChannel);
                                    Console.WriteLine($"[Cliente] Inscrito no canal: {subChannel}");
                                }
                                break;
                            case "q":
                                Console.WriteLine("Saindo...");
                                poller.Stop(); 
                                return; 
                            default:
                                Console.WriteLine("Opção inválida.");
                                break;
                        }
                    }
                }
            }
            catch (Exception e)
            {
                Console.WriteLine($"Erro fatal: {e.Message}");
            }
        }
    }
}