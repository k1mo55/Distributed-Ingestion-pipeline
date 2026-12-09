from .base import MessagePublisher
import aio_pika


class RabbitMQPublisher(MessagePublisher):
    
    def __init__(self , url:str , queue_name:str , connection_timeout: float = 10.0, close_timeout: float = 5.0):
        self.url = url
        self.queue_name = queue_name        
        self.connection = None
        self.channel = None
        
        
    async def connect(self)-> None:
        self.connection = await aio_pika.connect_robust(url=self.url)
        self.channel = await self.connection.channel(
            publisher_confirms=True , 
            on_return_raises=True
            )
        await self.channel.declare_queue(
            self.queue_name , 
            durable=True
            )

            
        
    async def publish(self , message: bytes ) -> None :
        rabbitmq_message = aio_pika.Message(
            body=message , 
            delivery_mode= aio_pika.DeliveryMode.PERSISTENT
        )
        
        if self.channel is None or self.channel.is_closed:
            raise RuntimeError("Publisher is not connected")
        
        await self.channel.default_exchange.publish(
            message= rabbitmq_message,
            routing_key= self.queue_name ,
            mandatory= True
        )    
        
    async def close(self) -> None:
        if self.connection is not None and not self.connection.is_closed:
            await self.connection.close()
        