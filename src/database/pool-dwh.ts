const query = (sql: string, param: []) => {
    return poolDwh.query(sql, param);
}

const Pool = require("pg").Pool;

export const poolDwh = new Pool({
    host: process.env.DB_DWH_HOST,
    port: +(process.env.DB_DWH_PORT || 5432),
    user: process.env.DB_DWH_USER,
    password: process.env.DB_DWH_PASSWORD,
    database: process.env.DB_DWH_NAME
})