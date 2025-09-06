using System.Text;
using RabbitMQ.Client;
using System.Threading;
using System.Threading.Channels;
using Google.Protobuf;
using RabbitMQ.Client.Events;
using System.Drawing;

namespace RabbitMQ_sender
{
    internal class Program
    {
        const string exchangeName = "6DoF";
        SixDof pBufSixDof;
        double positionDelta = 0.001f;
        double elevationLimit = 18000;
        double elevationDelta = 0.125f;
        double oriDelta = 0.125;
        double threadSleepMs = 8;
        public static void Main(string[] args)
        {
            new Program().run();
        }

        void run()
        {

            Console.WriteLine("Starting Sender....");
            int messageID = 0;
            var factory = new ConnectionFactory { HostName = "localhost" };
            using var connection = factory.CreateConnection();
            IModel channel = connection.CreateModel();

            Init();
            Thread recvThread;
            recvThread = new Thread(RecieveThread);
            recvThread.Start();

            do
            {
                //call update
                Update();                

                SendMessage(channel);
                messageID++;
                Thread.Sleep((int)threadSleepMs);
            } while (messageID < 1000);

            Console.WriteLine($"Sent {messageID} Messages");

            Console.ReadLine();
        }

        void Init()
        {
            //Init the Message
            pBufSixDof = new SixDof();
            pBufSixDof.Location = new Location();
            pBufSixDof.Orientation = new Orientation();
            pBufSixDof.Time = new DetailedTime();
            
            DateTime now = DateTime.Now;
            pBufSixDof.Time.Year = now.Year;
            pBufSixDof.Time.Month = now.Month;
            pBufSixDof.Time.Day = now.Day;

            //init to position
            pBufSixDof.Location.Latitude = 28.487957f;
            pBufSixDof.Location.Longitiude = -81.092511f;
            pBufSixDof.Location.Elevation = 66.0f;

            //init Orientation
            pBufSixDof.Orientation.Pitch = 0.0f;
            pBufSixDof.Orientation.Roll = 0.0f;
            pBufSixDof.Orientation.Yaw = 0.0f;            

        }

        void Update()
        {
            
            DateTime now = DateTime.Now;
            pBufSixDof.Time.Year = now.Year;
            pBufSixDof.Time.Month = now.Month;  
            pBufSixDof.Time.Day = now.Day;

            pBufSixDof.Time.Seconds = (now.Hour * 3600)+(now.Minute * 60)+now.Second;
            pBufSixDof.Time.Milliseconds = (double)now.Millisecond;

            //add to position
            pBufSixDof.Location.Latitude += positionDelta;
            pBufSixDof.Location.Longitiude += positionDelta;

            //update elevation
            double newElev = UpdateElevation(pBufSixDof.Location.Elevation);
            pBufSixDof.Location.Elevation = newElev;

            //update Orientation
            double newPitch = UpdateOriVar(pBufSixDof.Orientation.Pitch, 90.0f);
            double newRoll = UpdateOriVar(pBufSixDof.Orientation.Roll, 180.0f);
            double newYaw = UpdateOriVar(pBufSixDof.Orientation.Yaw, 180.0f);

            pBufSixDof.Orientation.Pitch = newPitch;
            pBufSixDof.Orientation.Roll = newRoll;
            pBufSixDof.Orientation.Yaw = newYaw;
        }

        double UpdateElevation(double i_elev)
        {
            //reverse direction
            if( (i_elev > elevationLimit) || (i_elev < 0) )
            {
                elevationDelta *= -1;
            }            

            i_elev += elevationDelta;

            return i_elev;
        }

        double UpdateOriVar(double i_oriVar, double i_limit)
        {
            if (Math.Abs(i_oriVar) > i_limit)
            {
                oriDelta *= -1;
            }
            
            i_oriVar += oriDelta;
            return i_oriVar;
        }

        void SendMessage(IModel i_channel)
        {
            byte[] body = pBufSixDof.ToByteArray();

            i_channel.BasicPublish(exchange: exchangeName,
                     routingKey: string.Empty,
                     basicProperties: null,
                     body: body);            
        }

        private void RecieveThread()
        {            
            Console.WriteLine("Starting Reciever....");

            var factory = new ConnectionFactory { HostName = "localhost" };
            using var connection = factory.CreateConnection();
            using var channel = connection.CreateModel();

            channel.ExchangeDeclare(exchangeName, ExchangeType.Fanout);

            Console.WriteLine(" [*] Waiting for messages.");

            var queueName = channel.QueueDeclare().QueueName;
            channel.QueueBind(queue: queueName,
                              exchange: exchangeName,
                              routingKey: string.Empty);

            var consumer = new EventingBasicConsumer(channel);
            consumer.Received += Consumer_Received;
            channel.BasicConsume(queue: queueName,
                     autoAck: true,
                     consumer: consumer);
            Console.WriteLine(" Press [enter] to exit.");
            Console.ReadLine();
        }

        private void Consumer_Received(object? sender, BasicDeliverEventArgs e)
        {
            var body = e.Body.ToArray();
            SixDof recvBuf = SixDof.Parser.ParseFrom(body);
            //get current time
            DateTime now = DateTime.Now;
            
            int seconds = (now.Hour * 3600) + (now.Minute * 60) + now.Second;
            double milliseconds = (double)now.Millisecond;                    
            
            double recvBufTime  = (double)recvBuf.Time.Seconds + (double)recvBuf.Time.Milliseconds / 1000.0f;
            double totalDelta   = ( (double)seconds + milliseconds / 1000.0f) - recvBufTime;
            double totalDeltaMs = totalDelta * 1000.0f;

            if (Math.Abs(totalDelta) > 0.2)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"!!!Time difference of: {totalDelta}s!!!!", Console.ForegroundColor);
            }
            else if(Math.Abs(totalDeltaMs) > 2* threadSleepMs)
            {
                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.WriteLine($"Frame overrun of: {totalDeltaMs - threadSleepMs}", Console.ForegroundColor);
            }
            else 
            {
                Console.ForegroundColor = ConsoleColor.Green;
                Console.WriteLine($"{recvBuf.Orientation.Roll}", Console.ForegroundColor);
            }
        }
    }
}