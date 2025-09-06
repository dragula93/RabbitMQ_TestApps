using System.Text;
using RabbitMQ.Client;
using System.Threading;
using System.Threading.Channels;
using RabbitMQ.Client.Events;

namespace RabbitMQ_recv
{
    internal class Program
    {
        const string exchangeName = "6DoF";
        static void Main(string[] args)
        {
            Console.WriteLine("Starting Reciever....");

            var factory = new ConnectionFactory { HostName = "100.70.92.128" };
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

        private static void Consumer_Received(object? sender, BasicDeliverEventArgs e)
        {
            var body = e.Body.ToArray();
            var message = Encoding.UTF8.GetString(body);
            Console.WriteLine(message);

            //throw new NotImplementedException();
        }
    }
}