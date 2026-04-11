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
- Todos los mensajes fueron identificados con el respectivo ID de cliente insertado al principio.  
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

### Aggregator

Consolida los datos de las distintas instancias de Sum.
Cuando se detecta el final de la ingesta, se calcula un top parcial y se envía esa información al Joiner.

### Joiner

Recibe tops parciales de las instancias del Aggregator.
Cuando se detecta el final de la ingesta, se envía el top final hacia el gateway para ser entregado al cliente.

## Limitaciones del esqueleto provisto

 - No se implementan mecanismos de sincronización que permitan escalar los controles Sum y Aggregator. En particular:
   - Las instancias de Sum se dividen el trabajo, pero solo una de ellas recibe la notificación de finalización en la ingesta de datos.
   - Las instancias de Sum realizan _broadcast_ a todas las instancias de Aggregator, en lugar de agrupar los datos por algún criterio y evitar procesamiento redundante.
  - No se maneja la señal SIGTERM, con la salvedad de los clientes y el Gateway.
