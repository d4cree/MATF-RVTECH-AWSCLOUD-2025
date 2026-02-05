const fetch = require('node-fetch');
const { DynamoDBClient } = require('@aws-sdk/client-dynamodb');
const { DynamoDBDocumentClient, QueryCommand, BatchWriteCommand, ScanCommand} = require('@aws-sdk/lib-dynamodb');
const reusify = require('reusify');
//const { BatchWriteCommand } = require('@aws-sdk/lib-dynamodb/dist-types');

const TABLE_NAME = process.env.CHARGERS_TABLE;
const OCM_URL = process.env.OCM_URL;
const OCM_API_KEY = process.env.OCM_API_KEY;

// Konfiguracija DynamoDB klijenta za LocalStack
const DYNAMODB_ENDPOINT = process.env.LOCALSTACK_HOSTNAME
  ? `http://${process.env.LOCALSTACK_HOSTNAME}:4566`
  : 'http://localhost:4566';

const client = new DynamoDBClient({
  endpoint: DYNAMODB_ENDPOINT,
  region: 'us-east-1',
});
const docClient = DynamoDBDocumentClient.from(client);

// CORS headers za frontend (dozvoli pristup sa S3 website-a)
const ALLOWED_ORIGIN = 'http://punjaci-website.s3-website.localhost.localstack.cloud:4566';
const corsHeaders = {
  'Access-Control-Allow-Origin': ALLOWED_ORIGIN,
  'Access-Control-Allow-Headers': 'Content-Type, Authorization',
  'Access-Control-Allow-Methods': 'GET, OPTIONS, POST, PUT, DELETE',
};

// Mapiranje ćirilice na latinicu
const cyrillicToLatinMap = {
  'А':'A','Б':'B','В':'V','Г':'G','Д':'D','Ђ':'Đ','Е':'E','Ж':'Ž','З':'Z','И':'I','Ј':'J','К':'K','Л':'L','М':'M',
  'Н':'N','О':'O','П':'P','Р':'R','С':'S','Т':'T','Ћ':'Ć','У':'U','Ф':'F','Х':'H','Ц':'C','Ч':'Č','Џ':'Dž','Ш':'Š',
  'а':'a','б':'b','в':'v','г':'g','д':'d','ђ':'đ','е':'e','ж':'ž','з':'z','и':'i','ј':'j','к':'k','л':'l','м':'m',
  'н':'n','о':'o','п':'p','р':'r','с':'s','т':'t','ћ':'ć','у':'u','ф':'f','х':'h','ц':'c','ч':'č','џ':'dž','ш':'š'
};

function transliterateToLatin(str) {
  return str.split('').map(c => cyrillicToLatinMap[c] || c).join('');
}

function canonicalTown(town) {
  return transliterateToLatin(town).toLowerCase().trim();
}

const normalizeTownName = (town, postcode) =>{
  if(!town && !postcode) return 'unknown';
  
  const t = town
  ? transliterateToLatin(town).toLowerCase().trim()
  : ' ';

  if(
    ['beograd', 'belgrade', 'belgrad'].includes(t) ||
    postcode?.startsWith('11')
  ) {
    return 'belgrade';
  }

  return t || 'unknown';
}


//SYNC

exports.syncOCMdata = async (event) => {
  console.log('Sync event:', JSON.stringify(event, null, 2));

  try {
    const response = await fetch(`${OCM_URL}?output=json&countrycode=RS&maxresults=200&key=${OCM_API_KEY}`);
    if (!response.ok) {
      throw new Error(`HTTP error! status: ${response.status}`);
    }

    const data = await response.json();

    const poiList = data.poiList || (Array.isArray(data) ? data : []);
    console.log(`Found ${poiList.length} POIs`);


    const itemsFromAPI = poiList
    .map(c => {
      const addressInfo = c.AddressInfo || {};
      const town = addressInfo.Town || addressInfo.City;
      const postcode = addressInfo.Postcode;
      const normalizeTown = normalizeTownName(town, postcode);
      const latitude = parseFloat(addressInfo.Latitude) || 0;
      const longitude = parseFloat(addressInfo.Longitude) || 0;
        
      return {
        PutRequest: { 
          Item: { 
            chargerId: c.ID?.toString() || `ocm-${Date.now()}`,
            town: normalizeTown,
            latitude,
            longitude,
            addressLine1: addressInfo.AddressLine1 || '',
            title: addressInfo.Title || '',
            ...c
            }
          }
        };
      });

    const allItems = [...itemsFromAPI];

    const batches = [];
    while(allItems.length) batches.push(allItems.splice(0, 25));

    let itemsInserted = 0

    for(const batch of batches){
      await docClient.send(new BatchWriteCommand({ RequestItems: { [TABLE_NAME]: batch }}));
      itemsInserted += batch.length;
    }

    console.log(`Synced ${itemsInserted} punjača iz OCM`);

    return {
      statusCode: 200,
      headers: corsHeaders,
      body: JSON.stringify({
        count: itemsInserted,
        deleted: 0,
        message: 'Sync completed successfully!',
      }),
    };

  } catch (error) {
    console.error('Greska pri sync-u:', error);
    return {
      statusCode: 500,
      headers: corsHeaders,
      body: JSON.stringify({ error: error.message }),
    }
  }
};

exports.handler = async (event) => {
  console.log('Event:', JSON.stringify(event, null, 2));

  // Preuzmi town iz path parametra
  const town = event.pathParameters?.town;
  
  if (!town) {
    return {
      statusCode: 400,
      headers: corsHeaders,
      body: JSON.stringify({ error: 'Town parametar je obavezan' }),
    };
  }

  const normalizedTownValue = normalizeTownName(decodeURIComponent(town), null);

  try {
    let items = [];
    let lastKey;

    do{
      // Query GSI TownIndex po gradu
      const scanResult = await docClient.send(new ScanCommand({
        TableName: TABLE_NAME,
        ExclusiveStartKey: lastKey,
      }));

      items = items.concat(scanResult.Items || []);
      lastKey = scanResult.LastEvaluatedKey;
    } while(lastKey);

    const chargers = items.filter(item => item.town === normalizedTownValue);

    console.log(`Pronađeno ${items.length || 0} punjača za grad: ${normalizedTownValue}`);

    return {
      statusCode: 200,
      headers: corsHeaders,
      body: JSON.stringify({
      town: decodeURIComponent(town),
      normalizedTown: normalizedTownValue,
      count: chargers.length,
      chargers,
      }),
    };
  } catch (error) {
    console.error('Greška pri query-ju DynamoDB:', error);
    return {
      statusCode: 500,
      headers: corsHeaders,
      body: JSON.stringify({ error: error.message }),
    };
  }
};
