package hu.blackbelt.judo.runtime.core.guice;

import com.google.inject.Inject;
import hu.blackbelt.judo.dao.api.DAO;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;

@Path("/calc")
public class CalcService {

    @Inject
    DAO dao;

    @GET
    @Path("/add/{a}/{b}")
    @Produces(MediaType.APPLICATION_JSON)
    public Double add(@PathParam("a") double a, @PathParam("b") double b) {
        return (a + b);
    }
}