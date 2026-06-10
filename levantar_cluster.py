import boto3
import json
import time

REGION = 'us-east-1'
KEY_NAME = 'vockey'

JOB_FLOW_ROLE = 'LabInstanceProfile' 
SERVICE_ROLE = 'LabRole'

NOMBRE_BUCKET = 'lab5bucket'

def crear_cluster_y_guardar_ips():
    print("1. Iniciando la creación del clúster EMR con Spark...")
    emr_client = boto3.client('emr', region_name=REGION)

    try:
        response = emr_client.run_job_flow(
            Name='Cluster-EMR-Spark-Vocareum',
            ReleaseLabel='emr-6.15.0', 
            LogUri=f's3://{NOMBRE_BUCKET}/emr-logs/', 
            Applications=[
                {'Name': 'Hadoop'},
                {'Name': 'Hive'},
                {'Name': 'Spark'} 
            ],
            Instances={
                'InstanceGroups': [
                    {
                        'Name': 'Master node',
                        'Market': 'ON_DEMAND',
                        'InstanceRole': 'MASTER',
                        'InstanceType': 'm4.large',
                        'InstanceCount': 1,
                    },
                    {
                        'Name': 'Core nodes',
                        'Market': 'ON_DEMAND',
                        'InstanceRole': 'CORE',
                        'InstanceType': 'm4.large',
                        'InstanceCount': 5, 
                    }
                ],
                'Ec2KeyName': KEY_NAME,
                'KeepJobFlowAliveWhenNoSteps': True, 
                'TerminationProtected': False,
            },
            VisibleToAllUsers=True,
            JobFlowRole=JOB_FLOW_ROLE, 
            ServiceRole=SERVICE_ROLE,  
        )

        cluster_id = response['JobFlowId']
        print(f"Clúster solicitado con éxito. ID asignado: {cluster_id}")
        print("\n2. Esperando a que AWS asigne las direcciones IP a las instancias...")

        cluster_ips = {'master': {}, 'esclavos': []}
        
        while True:
            master_response = emr_client.list_instances(ClusterId=cluster_id, InstanceGroupTypes=['MASTER'])
            core_response = emr_client.list_instances(ClusterId=cluster_id, InstanceGroupTypes=['CORE'])
            
            master_instances = master_response.get('Instances', [])
            core_instances = core_response.get('Instances', [])
            
            master_listas = [inst for inst in master_instances if 'PublicIpAddress' in inst]
            core_listas = [inst for inst in core_instances if 'PublicIpAddress' in inst]
            
            if len(master_listas) == 1 and len(core_listas) == 5:
                print("\nDirecciones de red detectadas.")
                
                inst_m = master_listas[0]
                cluster_ips['master'] = {
                    'id': inst_m.get('Ec2InstanceId'),
                    'ip_publica': inst_m.get('PublicIpAddress'),
                    'ip_privada': inst_m.get('PrivateIpAddress')
                }
                print(f"[MASTER]  IP Pública: {cluster_ips['master']['ip_publica']} | IP Privada: {cluster_ips['master']['ip_privada']}")
                
                for i, inst_c in enumerate(core_listas):
                    datos_esclavo = {
                        'id': inst_c.get('Ec2InstanceId'),
                        'ip_publica': inst_c.get('PublicIpAddress'),
                        'ip_privada': inst_c.get('PrivateIpAddress')
                    }
                    cluster_ips['esclavos'].append(datos_esclavo)
                    print(f"[ESCLAVO-{i+1}] IP Pública: {datos_esclavo['ip_publica']} | IP Privada: {datos_esclavo['ip_privada']}")
                
                break
            else:
                print(".", end="", flush=True)
                time.sleep(15)

        with open('cluster_ips.json', 'w') as f:
            json.dump(cluster_ips, f, indent=4)
            
        print("\nEstructura completada.")
        print("Las IPs se han guardado exitosamente en 'cluster_ips.json'.")

    except Exception as e:
        print(f"\nOcurrió un error durante la ejecución: {e}")

if __name__ == '__main__':
    crear_cluster_y_guardar_ips()