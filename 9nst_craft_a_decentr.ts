import { Web3Storage } from 'web3-storage';
import { GraphQLClient } from 'graphql-request';
import { ethers } from 'ethers';

interface IDataPipelineConfig {
  dataSource: string;
  dataProcessor: string;
  dataSink: string;
}

interface IDataPipeline {
  id: string;
  config: IDataPipelineConfig;
}

class DecentralizedDataPipelineIntegrator {
  private web3Storage: Web3Storage;
  private graphQLClient: GraphQLClient;
  private dataPipelines: IDataPipeline[];

  constructor(private readonly ethersProvider: ethers.providers.Provider) {
    this.web3Storage = new Web3Storage({ token: process.env.WEB3_STORAGE_TOKEN });
    this.graphQLClient = new GraphQLClient('https://example.com/graphql', {
      headers: {
        'Content-Type': 'application/json',
      },
    });
    this.dataPipelines = [];
  }

  async createDataPipeline(config: IDataPipelineConfig): Promise<IDataPipeline> {
    const id = ethers.utils.hexlify(ethers.utils.randomBytes(32));
    const dataPipeline: IDataPipeline = { id, config };
    this.dataPipelines.push(dataPipeline);
    await this.web3Storage.put([JSON.stringify(dataPipeline)], {
      onRoot: (cid) => {
        console.log(`Data pipeline configuration stored at ${cid}`);
      },
    });
    return dataPipeline;
  }

  async getDataPipeline(id: string): Promise<IDataPipeline | null> {
    const dataPipeline = this.dataPipelines.find((dp) => dp.id === id);
    if (!dataPipeline) return null;
    return dataPipeline;
  }

  async process(dataPipelineId: string, data: any): Promise<void> {
    const dataPipeline = await this.getDataPipeline(dataPipelineId);
    if (!dataPipeline) throw new Error(`Data pipeline not found: ${dataPipelineId}`);

    const { dataSource, dataProcessor, dataSink } = dataPipeline.config;

    // Fetch data from data source
    const response = await this.graphQLClient.request(dataSource, {
      variables: { data },
    });
    const inputData = response.data;

    // Process data using data processor
    const outputData = await this.graphQLClient.request(dataProcessor, {
      variables: { input: inputData },
    });

    // Store processed data in data sink
    await this.graphQLClient.request(dataSink, {
      variables: { output: outputData },
    });
  }
}

// Test case
const decentralDataPipelineIntegrator = new DecentralizedDataPipelineIntegrator(
  new ethers.providers.JsonRpcProvider('https://mainnet.infura.io/v3/YOUR_PROJECT_ID')
);

const dataPipelineConfig: IDataPipelineConfig = {
  dataSource: 'dataSourceQuery',
  dataProcessor: 'dataProcessorQuery',
  dataSink: 'dataSinkQuery',
};

decentralDataPipelineIntegrator
  .createDataPipeline(dataPipelineConfig)
  .then((dataPipeline) => {
    console.log(`Data pipeline created: ${dataPipeline.id}`);
    decentralDataPipelineIntegrator
      .process(dataPipeline.id, { foo: 'bar' })
      .then(() => {
        console.log('Data processed and stored successfully!');
      })
      .catch((error) => {
        console.error(error);
      });
  })
  .catch((error) => {
    console.error(error);
  });