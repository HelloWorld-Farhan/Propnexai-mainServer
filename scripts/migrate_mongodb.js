require('dotenv').config();
const { MongoClient } = require('mongodb');

// The old cloud database URL
const SOURCE_URI = process.env.SOURCE_DB_URL;

const TARGET_URI = process.env.DATABASE_URL;

async function migrateDatabase() {
    console.log("🚀 Starting MongoDB Migration from Cloud to Hostinger...");
    
    let sourceClient, targetClient;
    try {
        console.log("Connecting to Source (Cloud Database)...");
        sourceClient = new MongoClient(SOURCE_URI);
        await sourceClient.connect();
        const sourceDb = sourceClient.db("propnex");
        
        console.log("Connecting to Target (Hostinger Database)...");
        targetClient = new MongoClient(TARGET_URI);
        await targetClient.connect();
        const targetDb = targetClient.db("propnex");
        
        // Get all collections
        const collections = await sourceDb.listCollections().toArray();
        console.log(`Found ${collections.length} collections to migrate.`);
        
        for (const colInfo of collections) {
            const collectionName = colInfo.name;
            console.log(`\n📦 Migrating collection: ${collectionName}...`);
            
            const sourceCol = sourceDb.collection(collectionName);
            const targetCol = targetDb.collection(collectionName);
            
            // Clear existing data in target just in case
            await targetCol.deleteMany({});
            
            // Fetch all documents
            const docs = await sourceCol.find({}).toArray();
            
            if (docs.length > 0) {
                await targetCol.insertMany(docs);
                console.log(`✅ Successfully copied ${docs.length} documents.`);
            } else {
                console.log(`⏭️ Collection empty, skipping.`);
            }
        }
        
        console.log("\n🎉 MIGRATION COMPLETE! ALL DATA SUCCESSFULLY COPIED TO HOSTINGER!");
        
    } catch (error) {
        console.error("❌ Migration failed:", error);
    } finally {
        if (sourceClient) await sourceClient.close();
        if (targetClient) await targetClient.close();
    }
}

migrateDatabase();
