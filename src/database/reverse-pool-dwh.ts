const query = (sql: string, param: []) => {
    return poolDbDwh.query(sql, param);
}

const Pool = require("pg").Pool;

export const poolDbDwh = new Pool({
    host: process.env.DWH_DB_HOST,
    port: +(process.env.DWH_DB_PORT || 3306),
    user: process.env.DWH_DB_USER,
    password: process.env.DWH_DB_PASSWORD,
    database: process.env.DWH_DB_NAME
})