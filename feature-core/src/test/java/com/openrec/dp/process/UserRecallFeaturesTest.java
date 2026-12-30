package com.openrec.dp.process;

import static org.junit.Assert.assertEquals;

import java.util.Arrays;

import org.junit.Test;

import com.openrec.proto.model.User;

public class UserRecallFeaturesTest {
    @Test
    public void normalizesProfileAttributesForUserRecall() {
        User user = new User();
        user.setCity("Hangzhou");
        user.setGender("Female");
        user.setTags(Arrays.asList("Film", "Music"));
        assertEquals(Arrays.asList("city:hangzhou", "gender:female", "tags:film", "tags:music"),
            UserRecallFeatures.attributeTokens(user));
    }
}
