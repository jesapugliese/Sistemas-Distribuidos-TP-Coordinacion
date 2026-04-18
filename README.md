# Trabajo Práctico - Coordinación

El presente trabajo simula un sistema de control de stock de una verdulería con un conjunto de escenarios de creciente grado de complejidad y distribución donde se buscará como objetivo el correcto manejo de la complejidad del sistema distribuido.   

## Ejecución

`make up` : Inicia los contenedores del sistema y comienza a seguir los logs de todos ellos en un solo flujo de salida.

`make down`:   Detiene los contenedores y libera los recursos asociados.

`make logs`: Sigue los logs de todos los contenedores en un solo flujo de salida.

`make test`: Inicia los contenedores del sistema, espera a que los clientes finalicen, compara los resultados con una ejecución serial y detiene los contenederes.

`make switch`: Permite alternar rápidamente entre los archivos de docker compose de los distintos escenarios provistos.

## Elementos del sistema

![ ](./imgs/diagrama_de_robustez.jpg  "Diagrama de Robustez")
*Fig. 1: Diagrama de Robustez*

### Client

Lee un archivo de entrada y envía por TCP/IP pares (fruta, cantidad) al sistema.
Cuando finaliza el envío de datos, aguarda un top de pares (fruta, cantidad) y vuelca el resultado en un archivo de salida csv.
El criterio y tamaño del top dependen de la configuración del sistema. Por defecto se trata de un top 3 de frutas de acuerdo a la cantidad total almacenada.

#### Múltiples clientes: 

Para el manejo de múltiples clientes, se modificó el esqueleto otorgado del trabajo práctico para identificar los mensajes mandados a través del protocolo interno con un ID del cliente.  
Se notó lo siguiente: el nodo `gateway` guarda en una lista (`client_list`) pares de instancias de `MessageHandler` con sockets de clientes. Así, cada cliente tiene su propia instancia de `MessageHandler`. El nodo `gateway` envía el top de frutas a un cliente solo si pudo deserializar el mensaje del top recibido con la instancia de `MessageHandler` de ese mismo cliente.  
Para que cada cliente reciba su respectivo top de frutas, se definió que cada instancia de `MessageHandler` de cada cliente pueda deserializar el mensaje del top sólo si el mensaje es destinado al mismo cliente que creó la instancia del `MessageHandler`. Para ello:  
- Se definió un UUID al momento de instanciar un `MessageHandler`, que representará el ID del cliente que lo creó.  
  - Se eligió utilizar un UUID ya que el gateway no provee ningún tipo de ID de cliente al handler. Se pudo haber utilizado una variable global para el conteo de clientes e implementar un ID incremental, pero el UUID es una opción mucho más limpia.  
- Todos los mensajes fueron identificados con el respectivo ID de cliente.  
- Se utilizaron diccionarios en los nodos de `sum` y `aggregation` para no perder la referencia de a qué cliente pertenece cada suma de frutas.  
- Al momento de deserializar el top de frutas en el `gateway`, se verificó que el ID que llega en el mensaje sea igual al ID guardado en la instancia de `MessageHandler` del respectivo cliente y se devuelve el resto del mensaje. Sino se retorna `None`:  
  ```python
  # /src/gateway/message_handler/message_handler.py
  def deserialize_result_message(self, message):
        fields = message_protocol.internal.deserialize(message)
        if fields[0] == self._client_id:
            return fields[1:]
        return None
  ```

### Gateway

Es el punto de entrada y salida del sistema. Intercambia mensajes con los clientes y las colas internas utilizando distintos protocolos.

### Sum

Recibe pares  (fruta, cantidad) y aplica la función Suma de la clase `FruitItem`. Por defecto esa suma es la canónica para los números enteros, ej:

`("manzana", 5) + ("manzana", 8) = ("manzana", 13)`

Pero su implementación podría modificarse.
Cuando se detecta el final de la ingesta de datos envía los pares (fruta, cantidad) totales a los Aggregators.

#### Múltiples nodos Sum:

Al momento de manejar múltiples nodos Sum, se detectó la siguiente limitación en el esqueleto otorgado: las instancias de Sum se dividen el trabajo, pero solo una de ellas recibe la notificación de finalización en la ingesta de datos. Como solo una instancia de Sum recibía este mensaje, entonces solo esa instancia mandaba los resultados de las sumas realizadas del cliente especificado, y las otras instancias nunca mandaban las sumatorias del resto de frutas. Esta limitación se resolvió de la siguiente manera:  
1) **Tipos de mensajes**  
   Para facilitar la implementación, se definieron los siguientes tres tipos de mensajes que puede procesar el nodo Sum: `FRUIT_RECORD`, `END_OF_RECORDS`, y `END_OF_RECORDS_NOTIF`.  
2) **Exchange `sum_control_exchange`**  
   Además de consumir los mensajes de la cola `input_queue` en el hilo principal de `SumFilter`, se levantó otro thread a través del cual se reciben mensajes del exchange `sum_control_exchange`. El objetivo de este exchange es notificar a todos los nodos Sum de la llegada del mensaje `END_OF_RECORDS`. 
3) **Aviso a los demás nodos a través del exchange**  
   Cuando llega un `END_OF_RECORDS` a través de la `input_queue`, tan solo se hace:  
   ```python
   def _process_eof(self, client_id):
      self._publish_eof(client_id)
   ```
   El método es llamado desde el hilo principal, y se encarga de mandar a través del exchange un mensaje de tipo `END_OF_RECORDS_NOTIF`, de forma tal que todos los nodos lo reciban.
   - Nota sobre implementación: para poder enviar y recibir mensajes de un mismo exchange desde dos hilos distintos, se tuvo que cambiar ligeramente la implementación del middleware. En pika (RabbitMQ) las conexiones y channels no son thread-safe, para poder asegurar una comunicación segura se la separó en dos conexiones/channels independientes, cada uno para un único flujo (enviar o recibir). 
4) **Hilo sender**  
   El envío de mensajes fue separado en otro hilo, con el cual los hilos "consumers" se comunican a través de una cola, para poder manejar correctamente el cierre del sistema ante una señal SIGTERM. Al desacoplar el procesamiento del envío, se puede detener primero el consumo de mensajes y luego drenar la cola de envíos pendientes antes de finalizar el proceso.  
5) **Lock**  
   Se asumió que el mayor tiempo de procesamiento del mensaje `FRUIT_RECORD` se encontraría en el método `_process_data` (que es el encargado de realizar la suma), así que para evitar que se envíen los resultados de las sumatorias mientras los datos están siendo procesados, se colocó un lock. 
6) **Chequeo de cantidad de EOFs recibidos en Aggregation**  
   En el nodo de Agreggation, para asegurarse de haber recibido todos los mensajes de un respectivo cliente, se asegura se haber recibido tantos EOFs como cantidad de nodos Sum haya (lo sabe a través de su variable de entorno). Una vez recibidos, manda el resultado de la agregación al nodo Join.  
7) **Borrado de datos innecesarios**  
   Una vez enviados los mensajes tanto en Sum como en Aggregator de un cliente específico, se eliminan sus entradas de los diccionarios.  
8) **Elección de multithreading frente a multiprocessing**  
   Teniendo en cuenta las limitaciones del lenguaje Python frente al uso de threads, en particular el *Global Interpreter Lock* (GIL), que impide la ejecución simultánea de código Python en CPU dentro de un mismo proceso, se optó igualmente por el uso de multithreading. Esto debido a que en la implementación la carga del trabajo es principalmente de I/O ya que la comunicación se realiza a través de las colas de RabbitMQ, y los threads permiten solapar operaciones de espera de red sin necesidad de paralelismo de CPU. Usar multiprocessing implicaría más overhead por la creación de los procesos y no aportaría beneficios.  

### Aggregator

Consolida los datos de las distintas instancias de Sum.
Cuando se detecta el final de la ingesta, se calcula un top parcial y se envía esa información al Joiner.

#### Múltiples nodos Aggregator:

Al momento de manejar múltiples nodos Aggregator, se detectó la siguiente limitación en el esqueleto otorgado: las instancias de Sum realizan _broadcast_ a todas las instancias de Aggregator, en lugar de agrupar los datos por algún criterio y evitar procesamiento redundante. Esta limitación se resolvió de la siguiente manera:  
1) **Repartición de los mensajes a través de los exchanges**  
   Para evitar la redundancia al hacer _broadcast_, se decidió repartir los mensajes a través de los exchanges de la siguiente manera: a cada par (fruta, ID de cliente) se le asigna un ID de Aggregator (sabemos cuántos aggregators hay gracias a la variable de entorno `AGGREGATION_AMOUNT`). De esta manera, las sumatorias de las mismas frutas de un mismo cliente llegarán a un mismo nodo de agregación, quedando este con la suma final para esa fruta y ese cliente.  
2) **Tabla de routeo**  
   La asignación de los Aggregator para cada par (ID de cliente, fruta) fue hecha siguiendo la siguiente lógica: para que la asignación sea uniformemente distribuida, determinística, y minimizar la comunicación entre los nodos Sum, se optó por hacer uso de un hash determinístico y con una buena distribución para calcular el ID del Aggregator al que iría cada par.  
   ```python
   key = f"{client_id}:{fruit}".encode()
   hash_int = zlib.crc32(key)
   aggregator_id_sink = hash_int % AGGREGATION_AMOUNT
   ```  
   Para este caso nos bastaba con este hash. Como no necesitabamos garantizar seguridad ni resistencia a ataques, no se utilizó un hash criptográfico.  
3) **Tops parciales**  
   Cada nodo Aggregator irá calculando tops parciales sobre las sumatorias de frutas por cliente que tenga. Una vez recibidos los EOFs de cada nodo Sum, envía los tops parciales al nodo Join. Aclaración: en el nodo Aggregator se envía el mensaje de tops parciales haya o no haya un top parcial de ese cliente para que el nodo Join pueda "saber" cuándo calcular el top final.  

### Joiner

Recibe tops parciales de las instancias del Aggregator.
Cuando se detecta el final de la ingesta, se envía el top final hacia el gateway para ser entregado al cliente.

#### Múltiples réplicas:  

Con múltiples réplicas del nodo Aggregator, el nodo Join acumula los tops parciales recibidos hasta que alcanza `AGGREGATION_AMOUNT` tops parciales para el cliente específico. Una vez tiene todos los tops parciales del cliente, genera un top final que envía al nodo Gateway para que le llegue al cliente. 

## Escalabilidad

El sistema escala respecto a la cantidad de clientes y a la cantidad de nodos de control.  
Respecto a los clientes, cada uno se identifica con un ID (UUID), y en el gateway y los nodos intermedios (`Sum`, `Aggregator`, `Joiner`) se manejan estructuras indexadas por cliente, permitiendo el procesamiento de varios clientes a la vez sin mezclar sus estados. Además, el uso de las colas de RabbitMQ facilita el escalamiento horizontal ya que las colas desacoplan los productores de los consumidores y facilitan la incorporación de nuevos nodos.  
Respecto a los nodos de control, en `Sum` la carga se distribuye uniformemente mediante exchanges, mientras que en `Aggregator` se logra esto particionando el trabajo a través del uso de hashing determinístico. El `Joiner` es el punto final de sincronización, pero siendo que maneja poca cantidad de datos (solo combina los tops parciales), no representa una gran limitante de escalabilidad en escenarios de alta concurrencia.  
