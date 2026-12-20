from .base import MessagePublisher , MessageConsumer ,MessageHandler
import aio_pika
from collections.abc import Callable , Awaitable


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
        
        
class RabbitMQConsumer(MessageConsumer):
    
    def __init__(self , url: str , queue_name : str , prefetch_count: int = 1 ):
        self.queue_name = queue_name
        self.url = url 
        self.prefetch_count = prefetch_count
        self.connection = None
        self.channel = None
        self.queue = None
    
    async def connect(self) -> None:
        self.connection = await aio_pika.connect_robust(
            url=self.url
        )
        self.channel = await self.connection.channel()
        await self.channel.set_qos(
            prefetch_count=self.prefetch_count
        )
        self.queue = await self.channel.declare_queue(
            self.queue_name,
            durable=True
        )
    
    
    async def consume(self, handler: MessageHandler) -> None:
        if self.queue is None:
            raise RuntimeError("Consumer is not connected")

        async with self.queue.iterator() as queue_iterator:
            async for message in queue_iterator:
                async with message.process(requeue=False):
                    await handler(message.body)

    async def close(self) -> None:
        if self.connection is not None and not self.connection.is_closed:
            await self.connection.close()